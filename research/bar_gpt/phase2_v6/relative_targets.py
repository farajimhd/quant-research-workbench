"""Origin-anchored V6 output coordinates and matched decoder initialization."""
import math
from itertools import accumulate

import torch
from torch.nn import functional as F

from ..phase0_v7.transforms import coordinates, decode
from ..phase2_v5.model import HORIZONS, SLOTS
from ..phase2_v5.run_train import predict
from .model import ConsistencyEvaluation, ConsistencyGradients


PRICE = (0, 6, 12)
SHAPE = (1, 2, 3, 7, 8, 9, 13, 14, 15)
ACTIVITY_LEVELS = (4, 11, 17)
ACTIVITY = (4, 5, 10, 11, 16, 17)
LINK_CENTER = math.log(math.expm1(1))
NEAR_ZERO = .05


def output_layout(price, activity, shape="absolute"):
    modes = ["absolute"] * 18
    for mode, columns in ((price, PRICE), (activity, ACTIVITY if activity == "coord-ratio" else ACTIVITY_LEVELS),
                          (shape, SHAPE)):
        for index in columns:
            modes[index] = mode
    return modes


def center_readout(model, decoder, modes):
    """Zero the normalized rows being repurposed while preserving untouched rows."""
    if all(mode == "absolute" for mode in modes):
        return
    layer = model.head.heads
    matrix = decoder.decoder.weight.detach().double()
    inverse = torch.linalg.pinv(matrix)
    identity = torch.eye(len(modes), device=matrix.device, dtype=matrix.dtype)
    if not torch.allclose(matrix @ inverse, identity, atol=1e-8, rtol=1e-8):
        raise ValueError("Frozen readout does not have full row rank")
    active = torch.tensor([mode != "absolute" for mode in modes], device=matrix.device)
    with torch.no_grad():
        weight = layer.weight.view(SLOTS, 32, -1).double()
        bias = layer.bias.view(SLOTS, 32).double()
        layer.weight.copy_((weight - inverse[:, active] @ (matrix[active] @ weight)).flatten(0, 1))
        projected_bias = bias @ matrix[active].T + decoder.decoder.bias.detach().double()[active]
        layer.bias.copy_((bias - projected_bias @ inverse[:, active].T).flatten())


def positive_log_multiplier(value):
    """Log of a strictly positive multiplier, with zero head output centered at one."""
    x = value + LINK_CENTER
    return torch.where(x < -20, x, F.softplus(x.clamp_min(-20)).log())


class RelativeReadout:
    def __init__(self, teacher, modes):
        device = teacher.mean.device
        self.mean, self.scale = teacher.mean[:18], teacher.scale[:18]
        self.active = torch.tensor([mode != "absolute" for mode in modes], device=device)
        self.raw_ratio = torch.tensor([mode == "raw-ratio" for mode in modes], device=device)
        self.coord_ratio = torch.tensor([mode == "coord-ratio" for mode in modes], device=device)
        self.anchor_slots = torch.tensor(list(accumulate((0, *HORIZONS[:-1]))), device=device)
        self.slot_frame = torch.tensor([frame for frame, width in enumerate(HORIZONS) for _ in range(width)],
                                       device=device)
        # Fixed units keep the comparison reproducible across price bands. They
        # set loss/gradient scales, without clipping valid moves or targets.
        self.units = torch.tensor([.01 if j in PRICE else .001 if j in SHAPE else 1.
                                   for j in range(18)], device=device)

    def reference(self, logs, valid, *, include_encoded=False):
        code, observed = coordinates(torch.where(valid, logs, 0), valid)
        encoded = (code, observed)
        observed = observed.clone()
        # A filled close is useful for shape algebra, but cannot serve as an
        # actually observed price anchor. Missing anchors use the frozen center.
        observed[..., 0] = valid[..., 3]
        observed[..., 6] = valid[..., 9]
        observed[..., 12] = valid[..., 15]
        anchor = torch.where(observed, code, self.mean)
        near_zero = self.coord_ratio & (anchor.abs() < NEAR_ZERO)
        divisor = torch.where(self.coord_ratio & ~near_zero, anchor, 1.)
        result = (anchor, divisor, observed, near_zero)
        return (*result, encoded) if include_encoded else result

    def decode(self, output, anchor_logs, anchor_valid):
        # Every horizon of a timeframe shares the same last completed bar.
        # Construct its nonlinear coordinates once, then broadcast the result.
        anchor, divisor, observed, near_zero, encoded = self.reference(
            anchor_logs.index_select(1, self.anchor_slots), anchor_valid.index_select(1, self.anchor_slots),
            include_encoded=True)
        anchor, divisor, observed, near_zero = (
            value.index_select(1, self.slot_frame) for value in (anchor, divisor, observed, near_zero))
        encoded = tuple(value.index_select(1, self.slot_frame) for value in encoded)
        prediction = output["normalized"] * self.units
        # A raw ratio must be above -1. Use a smooth positive link rather than
        # clipping a forecast or excluding a valid target.
        multiplier = positive_log_multiplier(prediction)
        delta = torch.where(self.raw_ratio, multiplier, prediction * divisor)
        code = torch.where(self.active, anchor + delta, output["code"])
        ratio = torch.where(self.raw_ratio, multiplier.expm1(), prediction)
        return dict(code=code, logs=decode(code), normalized=(code-self.mean)/self.scale,
                    relative=ratio, anchor=anchor, divisor=divisor, reference_observed=observed,
                    near_zero=near_zero, encoded_anchor=encoded)

    def add_coordinate_error(self, output, logs, valid):
        target, observed = coordinates(torch.where(valid, logs, 0), valid)
        output["encoded_targets"] = (target, observed)
        # Only raw-ratio coordinates require expm1. Other channels never see
        # that operation's dynamic range, even in graph-padded batches.
        difference = target - output["anchor"]
        ratio = torch.where(self.raw_ratio, torch.where(self.raw_ratio, difference, 0).expm1(),
                            difference / output["divisor"])
        residual = (output["relative"] - ratio) / self.units
        absolute = output["normalized"] - (target-self.mean)/self.scale
        error = torch.where(observed, torch.where(self.active, residual, absolute), 0)
        output["relative_coordinate_error"] = F.smooth_l1_loss(error, torch.zeros_like(error), reduction="none")
        return observed


class RelativeOutput:
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.relative = RelativeReadout(teacher, args.relative_modes)

    def forecast(self, inputs, anchors):
        coordinates_only = predict(self.model, self.teacher, inputs, self.args, coordinate_only=True)
        return self.relative.decode(coordinates_only, *anchors[:2])


class RelativeGradients(RelativeOutput, ConsistencyGradients):
    def objective(self, forecast, logs, valid, anchors):
        self.relative.add_coordinate_error(forecast, logs, valid)
        return super().objective(forecast, logs, valid, anchors)


class TrialEvaluation(ConsistencyEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.activity_indices = torch.tensor((4, 5, 10, 11, 16, 17), device="cuda")
        self.activity = torch.zeros((6, 6), device="cuda", dtype=torch.float64)
        self.spread = torch.zeros(3, device="cuda", dtype=torch.float64)

    def reset(self):
        super().reset()
        self.activity.zero_()
        self.spread.zero_()

    def objective(self, out, logs, valid, anchors):
        anchor, anchor_valid = anchors[:2]
        index = self.activity_indices
        prediction, target, known = (field.index_select(-1, index).double()
                                     for field in (out["logs"], logs, anchor))
        keep = valid.index_select(-1, index)
        paired = keep & anchor_valid.index_select(-1, index)
        raw_prediction, raw_target, raw_known = (field.expm1() for field in (prediction, target, known))
        activity_terms = (keep, paired, paired & ((prediction-known).sign() == (target-known).sign()),
                          keep & (raw_prediction < 0), torch.where(keep, (raw_prediction-raw_target).abs(), 0),
                          torch.where(paired, (raw_known-raw_target).abs(), 0))
        self.activity.add_(torch.stack([value.sum((0, 1)) for value in activity_terms]))
        quoted = valid[..., 9] & valid[..., 15]
        spread = out["logs"][..., 15].double().exp() - out["logs"][..., 9].double().exp()
        actual = logs[..., 15].double().exp() - logs[..., 9].double().exp()
        self.spread.add_(torch.stack((quoted.sum(), (quoted & (spread < 0)).sum(),
                                     torch.where(quoted, (spread-actual).abs(), 0).sum())))
        return super().objective(out, logs, valid, anchors)

    def result(self, count):
        report = super().result(count)
        for name, (observed, paired, hits, negative, error, baseline) in zip(
                ("trade_volume", "trade_count", "bid_size", "bid_count", "ask_size", "ask_count"),
                self.activity.T.tolist()):
            prefix = f"trial/activity/{name}/"
            report.update({prefix+"count": int(observed), prefix+"paired": int(paired),
                           prefix+"direction_pct": 100*hits/max(paired, 1), prefix+"negative": int(negative),
                           prefix+"mae": error/max(observed, 1), prefix+"persistence_mae": baseline/max(paired, 1)})
        quoted, crossed, error = self.spread.tolist()
        report.update({"trial/spread/count":int(quoted), "trial/spread/mae":error/max(quoted, 1),
                       "trial/spread/crossed_pct":100*crossed/max(quoted, 1)})
        return report


class RelativeEvaluation(RelativeOutput, TrialEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.anchor_counts = torch.zeros(3, device="cuda", dtype=torch.int64)

    def reset(self):
        super().reset()
        self.anchor_counts.zero_()

    def objective(self, out, logs, valid, anchors):
        observed = self.relative.add_coordinate_error(out, logs, valid) & self.relative.active
        self.anchor_counts.add_(torch.stack((observed.sum(), (observed & ~out["reference_observed"]).sum(),
                                            (observed & out["near_zero"]).sum())))
        return super().objective(out, logs, valid, anchors)

    def result(self, count):
        total, missing, near_zero = self.anchor_counts.tolist()
        return {**super().result(count), "relative/scored_coordinates": total,
                "relative/missing_anchor_pct": 100 * missing / max(total, 1),
                "relative/near_zero_fallback_pct": 100 * near_zero / max(total, 1)}
