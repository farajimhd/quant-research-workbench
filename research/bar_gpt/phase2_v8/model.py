"""V6 forecast trunk with forming readouts and causal Phase 2 V8 objectives."""
import torch
from torch import nn

from ..phase2_v5.model import SLOTS, NAMES
from ..phase2_v5.objectives import forecast_objective
from ..phase2_v5.run_train import predict
from ..phase2_v6.close_trials import QuoteForecast
from ..phase2_v6.model import CachedEvaluation, CachedGradients
from ..phase2_v6.relative_targets import RelativeReadout
from .data import STARTS
from .objectives import Consistency, forming_loss


class ForecastHead(nn.Module):
    def __init__(self, parent):
        super().__init__()
        self.context, self.heads = parent.context, parent.heads
        self.forming = nn.Linear(parent.heads.in_features, 4 * 32)

    def encode(self, summaries):
        return self.context(summaries.flatten(1))

    def forward(self, summaries):
        embedding = self.encode(summaries)
        future, forming = self.heads(embedding), self.forming(embedding)
        return torch.cat((future, forming), -1).reshape(-1, SLOTS+4, 32)


class FormingForecast(QuoteForecast):
    def __init__(self, parent):
        super().__init__(parent)
        self.head = ForecastHead(self.head)
        self.partial_projection = nn.Linear(37, 64, bias=False)
        nn.init.zeros_(self.partial_projection.weight)

    def summaries(self, inputs):
        *base, partial = inputs
        summaries = super().summaries(base)
        return torch.cat((summaries[:, :1], summaries[:, 1:] + self.partial_projection(partial)), 1)

    @torch.no_grad()
    def load_parent(self, parent):
        missing, unexpected = self.load_state_dict(parent, strict=False)
        if set(missing) != {"head.forming.weight", "head.forming.bias", "partial_projection.weight"} or unexpected:
            raise ValueError(f"V6 state differs: {missing=}, {unexpected=}")
        for i, slot in enumerate(STARTS[1:]):
            self.head.forming.weight[i*32:(i+1)*32].copy_(self.head.heads.weight[slot*32:(slot+1)*32])
            self.head.forming.bias[i*32:(i+1)*32].copy_(self.head.heads.bias[slot*32:(slot+1)*32])


def mask_prices(valid, references):
    return (valid.unflatten(-1, (3, 6)) &
            torch.cat((references[:, None, :, None].expand(len(valid), valid.shape[1], 3, 4),
                       torch.ones_like(valid.unflatten(-1, (3, 6))[..., 4:])), -1)).flatten(-2)


class FormingOutput:
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.future = RelativeReadout(teacher, args.relative_modes)
        self.forming = RelativeReadout(teacher, args.relative_modes, (1, 1, 1, 1))
        self.consistency = Consistency(teacher.mean.device)

    def forecast(self, inputs, anchors):
        output = predict(self.model, self.teacher, inputs, self.args, coordinate_only=True)
        future = {key: value[:, :SLOTS] for key, value in output.items()}
        forming = {key: value[:, SLOTS:] for key, value in output.items()}
        base, base_ok = anchors[:2]
        ends = (10, 16, 17, 18)
        references = torch.stack([base[:, slot] for slot in ends], 1)
        reference_masks = torch.stack([base_ok[:, slot] for slot in ends], 1)
        future = self.future.decode(future, base, base_ok, separate_close=self.args.separate_trade_close)
        future["frame_losses"] = None
        return future, self.forming.decode(forming, references, reference_masks)

    def loss_parts(self, predictions, logs, valid, anchors, *, diagnostic=False, components=False):
        future, forming = predictions
        (base, base_ok, labels, labels_ok, prefix, prefix_ok, matches,
         extrema, extrema_ok, _, latest_ok) = anchors
        valid = mask_prices(valid, latest_ok)
        labels_ok = mask_prices(labels_ok, latest_ok)
        self.future.add_coordinate_error(future, logs, valid)
        self.forming.add_coordinate_error(forming, labels, labels_ok)
        base_loss, detail = forecast_objective(
            self.teacher, future, logs, valid, self.args.loss_weights, (base, base_ok),
            return_components=components, return_original=not components)
        latest_log = torch.stack((base[:, 0, 3], base[:, 0, 9], base[:, 0, 15]), -1)
        form_loss = self.args.forming_weight * forming_loss(
            forming, labels, labels_ok, latest_log[:, None], self.args.loss_weights)
        cross, totals = self.consistency(torch.cat((future["logs"], forming["logs"]), 1),
                                         torch.cat((logs, labels), 1), torch.cat((valid, labels_ok), 1),
                                         torch.where(latest_ok, latest_log, 0).exp(), prefix, prefix_ok,
                                         matches, extrema, extrema_ok, diagnostics=diagnostic)
        cross = self.args.consistency_weight * cross
        return base_loss + form_loss + cross, detail, form_loss, cross, totals


class FormingGradients(FormingOutput, CachedGradients):
    component_names = CachedGradients.component_names + ("forming", "cross_timeframe") + tuple(
        f"base/{name}" for name in NAMES)

    def objective(self, predictions, logs, valid, anchors):
        loss, baseline, forming, cross, _ = self.loss_parts(predictions, logs, valid, anchors, components=True)
        self.components = torch.cat((baseline, torch.stack((forming, cross)), predictions[0]["frame_losses"])).detach()
        return loss


class FormingEvaluation(FormingOutput, CachedEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.grouped = torch.zeros((4, 5, 3, 7), device="cuda", dtype=torch.float64)
        self.alignment = torch.zeros((8, 6), device="cuda", dtype=torch.float64)
        self.losses = torch.zeros(3, device="cuda", dtype=torch.float64)
        self.forming_invalid = torch.zeros((), device="cuda", dtype=torch.int64)
        self.lead_bands = torch.arange(5, device="cuda")

    def reset(self):
        super().reset()
        for tensor in (self.grouped, self.alignment, self.losses, self.forming_invalid):
            tensor.zero_()

    def compute(self, inputs, logs, valid, raw, last, last_valid, *anchors):
        future, forming = self.forecast(inputs, anchors)
        scored = mask_prices(valid, anchors[-1])
        detail = self.stats.add(future, scored, (raw, last, last_valid))
        loss, original, form_loss, cross, consistency = self.loss_parts(
            (future, forming), logs, valid, anchors, diagnostic=True)
        self.alignment.add_(consistency)
        self.losses.add_(torch.stack((form_loss, cross, torch.ones_like(form_loss))) * valid.any((1, 2)).sum())
        labels, labels_ok = anchors[2:4]
        predicted = forming["logs"]
        keep = mask_prices(labels_ok, anchors[-1])
        self.forming_invalid.add_((keep & ~predicted.isfinite()).sum())
        pred, target = (value.unflatten(-1, (3, 6))[..., 3].double().exp() for value in (predicted, labels))
        ref = last[:, :1].double()
        move, guessed = target-ref, pred-ref
        threshold = ref * .0001
        down, up = move < -threshold, move > threshold
        pdown, pup = guessed < -threshold, guessed > threshold
        counts = torch.stack((torch.ones_like(move), (pred-target).abs(), move.abs(),
                              down, up, down & pdown, up & pup), -1)
        fields = torch.where(keep.unflatten(-1, (3, 6))[..., 3, None], counts, 0)
        lead = ((1-anchors[-2])*5).long().clamp(0, 4)
        # Reduce each timeframe's five buckets as a batched matrix product.
        # Per-batch class counts are exactly representable in FP32. Accumulate
        # error sums across batches in FP64, with no contended per-origin atomics.
        membership = (lead[..., None] == self.lead_bands).permute(1, 2, 0).float()
        statistics = fields.flatten(2).transpose(0, 1).float()
        self.grouped.add_(torch.bmm(membership, statistics).reshape_as(self.grouped))
        return (loss, original, detail) if self.args.forecast_evidence else (loss, original)

    def result(self, count):
        report = super().result(count)
        report["forming_nonfinite"] = int(self.forming_invalid)
        report["nonfinite"] += report["forming_nonfinite"]
        form, cross, n = self.losses.tolist()
        report.update(forming_loss=form/max(n, 1), cross_timeframe_loss=cross/max(n, 1))
        for frame, values in zip(NAMES[1:], self.grouped.tolist()):
            for bucket, streams in enumerate(values):
                for stream, (pairs, err, naive, down, up, dh, uh) in zip(("trade", "bid", "ask"), streams):
                    prefix = f"forming/{frame}/lead{bucket+1}/{stream}/"
                    report[prefix+"pairs"] = int(pairs)
                    report[prefix+"down_pairs"] = int(down)
                    report[prefix+"up_pairs"] = int(up)
                    if pairs:
                        report[prefix+"comparable_close_mae"] = err/pairs
                        report[prefix+"persistence_close_mae"] = naive/pairs
                    if down:
                        report[prefix+"down_recall_pct"] = 100*dh/down
                    if up:
                        report[prefix+"up_recall_pct"] = 100*uh/up
        for i, (pairs, _, bound_pairs, bound_loss, closes, err) in enumerate(self.alignment.tolist()):
            prefix = f"cross_timeframe/{NAMES[i//2]}_to_{NAMES[i//2+1]}/{'forming' if i%2 else 'next'}/"
            report[prefix+"field_pairs"] = int(pairs)
            report[prefix+"complete_trade_ohlc_pairs"] = int(closes)
            report[prefix+"partial_extrema_pairs"] = int(bound_pairs)
            if bound_pairs:
                report[prefix+"partial_extrema_loss"] = bound_loss/bound_pairs
            if closes:
                report[prefix+"trade_ohlc_disagreement_dollars"] = err/(4*closes)
        return report
