"""Reuse the V6 network while training the bar encoder in each optimizer step."""
import torch
from torch import nn
from torch.nn import functional as F

from ..phase0_v7.transforms import coordinates, decode
from ..phase2_v5.model import HORIZONS, Forecast
from ..phase2_v5.objectives import forecast_objective
from ..phase2_v6 import consistency
from ..phase2_v6.close_trials import QuoteForecast
from ..phase2_v6.relative_targets import ACTIVITY, PRICE, center_readout, output_layout

RAW_ACTIVITY = (4, 5, 10, 11, 16, 17)


def anchor_logs(logs, valid):
    """Gather the most recent observed activity in each completed 64-bar window."""
    indexes = torch.arange(len(logs), device=logs.device)[:, None]
    columns = (3, *RAW_ACTIVITY)
    values = logs[:, columns]
    known = valid[:, columns]
    last = torch.where(known, indexes, -1).cummax(0).values
    return values, last


def context_delta(anchor, valid):
    """Translate cached absolute coordinates without redoing high/low fills."""
    price, volume, trades, bid, bids, ask, asks = anchor.unbind(-1)
    q = valid[..., [4, 10, 16]]
    mean = ((torch.stack((volume, bid, ask), -1) * q).sum(-1) / q.sum(-1).clamp_min(1))
    bid_dev = torch.where(q[..., 1], bid - mean, 0.)
    ask_dev = torch.where(q[..., 2], ask - mean, 0.)
    zero = torch.zeros_like(price)
    completed_volume = mean - bid_dev - ask_dev
    trade_count = torch.where(valid[..., 5], completed_volume - trades, 0.)
    return torch.stack((price, zero, zero, zero, mean, trade_count,
                        price, zero, zero, zero, bid_dev, bids,
                        price, zero, zero, zero, ask_dev, asks), -1)


def raw_reference(anchors):
    price, volume, trades, bid, bids, ask, asks = anchors.unbind(-1)
    return torch.stack((price, price, price, price, volume, trades,
                        price, price, price, price, bid, bids,
                        price, price, price, price, ask, asks), -1)


def decode_targets(code, ref, scale, center, embedding=None):
    """Convert relative V7 output rows to the inherited native log schema."""
    relative_code = code * scale + center
    market = decode(relative_code) + ref
    # Keep V6's isolated first trade-close geometry while preserving
    # the numerical definition of every OHLC field.
    close, body, high, low = relative_code[:, 0, :4].unbind(-1)
    closed = close.detach()
    opened = closed + body
    shape = torch.stack((opened, torch.maximum(opened, closed) + high,
                         torch.minimum(opened, closed) - low), -1)
    market[:, 0, :3] = shape + ref[:, 0, :3]
    native_code = relative_code.clone()
    native_code[..., 5] += ref[..., 4] - ref[..., 5]
    return dict(logs=market, code=native_code, normalized=code, relative_code=relative_code,
                reference=ref, separate_trade_close=True, supervise_raw_trade_count=True,
                embedding=embedding)


class JointForecast(nn.Module):
    def __init__(self, teacher, previous):
        super().__init__()
        self.teacher = teacher
        self.net = QuoteForecast(Forecast()).to(teacher.mean.device)
        self.net.load_state_dict(previous)
        teacher.requires_grad_(False)
        for module in (teacher.stem, teacher.blocks, teacher.readout, teacher.decoder):
            module.requires_grad_(True)
        # The copied head still knows local candle shape. Center the redefined
        # level rows at persistence without changing those shape outputs.
        center_readout(self.net, teacher, output_layout("raw-ratio", "coord-ratio"))
        levels = (*PRICE, *ACTIVITY)
        self.register_buffer("input_center", teacher.mean.clone())
        self.input_center[list(levels)] = 0
        self.register_buffer("output_scale", teacher.scale[:18].clone())
        self.output_scale[list(PRICE)] = .01
        self.register_buffer("output_center", self.input_center[:18].clone())
        self.register_buffer("slot_frame", torch.repeat_interleave(torch.arange(5), torch.tensor(HORIZONS)))
        self.precision = "fp32"

    def set_precision(self, precision):
        self.precision = precision
        self.teacher.configure_execution(precision=precision)

    def bar_features(self, bank, index, anchors):
        history = index[..., None] + self.net.offsets
        code, observed, valid = (field[history] for field in bank)
        relative = code[..., :18] - context_delta(anchors[..., None, :].expand(*history.shape, 7), valid[..., :18])
        code = torch.cat((relative, code[..., 18:]), -1)
        scaled = torch.where(observed, (code - self.input_center) / self.teacher.scale, 0.)
        scaled = torch.where(self.teacher.geometry_mask, torch.asinh(scaled), scaled)
        # V6 already leaves position to the temporal encoder.
        scaled[..., 18] = 0.
        return torch.stack((scaled, observed, valid), -1)

    def encode_windows(self, features):
        t = self.teacher
        size = features.shape[:-2]
        flat = features.flatten(0, -3).flatten(1)
        x = t.readout(t.blocks(t.stem(flat).float())).view(*size, 32).float()
        return self.net.temporal(x.flatten(-2))

    def forward(self, inputs):
        bank, ends, anchors, quote, reuse_windows = inputs
        with torch.autocast(ends.device.type, dtype=torch.bfloat16, enabled=self.precision == "bf16"):
            if reuse_windows:
                summaries = []
                for f in range(ends.shape[1]):
                    # Local anchors are fixed for all origins sharing a completed
                    # endpoint. Share its live autograd graph within this update.
                    ends_f = ends[:, f].contiguous()
                    unique, inverse = ends_f.unique(return_inverse=True)
                    first = torch.full_like(unique, len(ends_f))
                    first.scatter_reduce_(0, inverse, torch.arange(len(ends_f), device=ends.device),
                                          reduce="amin", include_self=True)
                    features = self.bar_features(bank, unique, anchors[first, f])
                    summaries.append(self.encode_windows(features)[inverse])
                summaries = torch.stack(summaries, 1)
            else:
                summaries = self.encode_windows(self.bar_features(bank, ends, anchors))
            first = summaries[:, :1] + self.net.quote_projection(quote)[:, None]
            summary = torch.cat((first, summaries[:, 1:]), 1)
            latent = self.net.head.encode(summary)
        with torch.autocast(ends.device.type, enabled=False):
            slots = self.net.head.heads(latent.float()).reshape(len(ends), -1, 32)
            code = F.linear(slots, self.teacher.decoder.weight, self.teacher.decoder.bias)
            ref = raw_reference(anchors.index_select(1, self.slot_frame))
            return decode_targets(code, ref, self.output_scale, self.output_center, latent.float())


def coordinate_errors(prediction, target, valid, scale):
    relative, known = coordinates(torch.where(valid, target - prediction["reference"], 0.), valid)
    known[..., 5] = valid[..., 5]
    error = (prediction["relative_code"] - relative) / scale
    prediction["relative_coordinate_error"] = F.smooth_l1_loss(
        torch.where(known, error, 0.), torch.zeros_like(error), reduction="none")
    prediction["encoded_targets"] = coordinates(torch.where(valid, target, 0.), valid)
    return known


def objective(model, prediction, target, valid, anchors, weights, alignment_weight):
    coordinate_errors(prediction, target, valid, model.output_scale)
    result = forecast_objective(model.teacher, prediction, target, valid, weights, anchors[:2])
    return result + alignment_weight * consistency.loss(
        consistency.sums(prediction["logs"], target, valid, anchors[-1]))
