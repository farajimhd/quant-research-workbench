"""Source-masked forming supervision and exact cross-frame rollups."""
import torch
from torch.nn import functional as F

from .data import CHILD_SLOTS, FIELDS, STARTS
from ..phase2_v5.model import SLOTS


def robust(error):
    return F.smooth_l1_loss(error, torch.zeros_like(error), reduction="none")


def balanced_mean(errors, keep, *, dim=0):
    counts = keep.sum(dim)
    means = torch.where(keep, errors, 0).sum(dim) / counts.clamp_min(1)
    return means.sum() / (counts > 0).sum().clamp_min(1)


def forming_loss(output, target, valid, anchor, weights):
    logs = output["logs"]
    predicted_price = logs.unflatten(-1, (3, 6))[..., :4]
    actual_price = target.unflatten(-1, (3, 6))[..., :4]
    price_keep = valid.unflatten(-1, (3, 6))[..., :4]
    delta = torch.where(price_keep, predicted_price - actual_price, 0)
    price = balanced_mean(robust(1000 * delta), price_keep)
    # Keep the zero-safe activity coordinate supervision used by V6.
    coord = output["relative_coordinate_error"]
    observed = output["encoded_targets"][1]
    activity = balanced_mean(coord.unflatten(-1, (3, 6))[..., 4:],
                             observed.unflatten(-1, (3, 6))[..., 4:])
    close = predicted_price[..., 3] - anchor
    move = actual_price[..., 3] - anchor
    # Balance down and up supervision so small/flat moves cannot dominate it.
    margin = move.abs().clamp_max(.001)
    error = robust((margin - move.sign() * close).relu() * 1000)
    direction_losses = [balanced_mean(error, price_keep[..., 3] & (move * sign > 0)) for sign in (-1, 1)]
    geometry = balanced_mean(robust(1000 * (predicted_price[..., 1] - predicted_price[..., 2]
                                           - actual_price[..., 1] + actual_price[..., 2])),
                             price_keep[..., 1] & price_keep[..., 2])
    return weights.price * price + weights.activity * activity + weights.coordinate * geometry + (
        weights.direction * sum(direction_losses) / 2)


def native_fields(logs, valid, fields):
    # Only audited composable fields are used here. Quote OHLC includes carried
    # projections, proving a different reducer from a simple OHLC rollup.
    selected = logs.index_select(-1, fields)
    # Forecast activity coordinates can temporarily exceed the FP32 exp range.
    # Keep both the inverse and the asinh-normalized residual in FP64: masking
    # an already overflowed inverse can leave 0 * inf in its backward pass.
    selected = torch.where(valid, selected, 0).double()
    quantities = (False, False, False, False, True, True, False, True, False, True)
    return torch.stack([value.expm1() if activity else value.exp()
                        for value, activity in zip(selected.unbind(-1), quantities)], -1)


def rollup(child, valid, selected, prefix, prefix_valid):
    """Coarse trade OHLC/volume/count and terminal quote close/size."""
    # The forming slot, if present, is ordered before the fully future slots.
    n = child.shape[-2]
    index = torch.arange(n, device=child.device)
    first = torch.where(selected, index, n).amin(-1).clamp_max(n-1)
    last = torch.where(selected, index, -1).amax(-1).clamp_min(0)
    def pick(values, indices):
        gather = indices[..., None, None].expand(*indices.shape, 1, values.shape[-1])
        return values.gather(-2, gather).squeeze(-2)
    a, z = pick(child, first), pick(child, last)
    child_ok = (valid | ~selected[..., None]).all(-2)
    high = torch.where(selected, child[..., 1], -torch.inf).amax(-1)
    low = torch.where(selected, child[..., 2], torch.inf).amin(-1)
    high = torch.where(prefix_valid[..., 1], torch.maximum(high, prefix[..., 1]), high)
    low = torch.where(prefix_valid[..., 2], torch.minimum(low, prefix[..., 2]), low)
    totals = torch.where(selected[..., None], child[..., 4:6], 0).sum(-2)
    totals = totals + torch.where(prefix_valid[..., 4:6], prefix[..., 4:6], 0)
    values = torch.cat((torch.where(prefix_valid[..., 0], prefix[..., 0], a[..., 0])[..., None],
                        high[..., None], low[..., None], z[..., 3:4], totals, z[..., 6:]), -1)
    keep = torch.cat((child_ok[..., :6], pick(valid, last)[..., 6:]), -1) & selected.any(-1, keepdim=True)
    return torch.where(keep, values, 0), keep


class Consistency:
    """Batch adjacent frames in two groups to limit padding and GPU launches."""

    def __init__(self, device):
        self.groups = []
        for first, stop in ((0, 2), (2, 4)):
            frames = range(first, stop)
            width = max(len(CHILD_SLOTS[f]) for f in frames)
            children = torch.tensor([CHILD_SLOTS[f] + (0,) * (width-len(CHILD_SLOTS[f]))
                                     for f in frames], device=device)
            direct = torch.tensor([(STARTS[f+1], SLOTS+f) for f in frames], device=device)
            self.groups.append((slice(first, stop), width, children, direct))
        self.fields = torch.tensor(FIELDS, device=device)
        self.price = torch.tensor((True, True, True, True, False, False, True, False, True, False), device=device)
        self.reference_fields = torch.tensor((0, 0, 0, 0, 0, 0, 1, 0, 2, 0), device=device)

    def __call__(self, outputs, targets, valid, latest, prefix, prefix_valid, layouts,
                 observed_extrema, observed_extrema_valid, *, diagnostics=False):
        valid = valid.index_select(-1, self.fields)
        pred = native_fields(outputs, valid, self.fields)
        actual = native_fields(targets, valid, self.fields)
        price_factor = (1000 / latest.index_select(-1, self.reference_fields).clamp_min(1e-12))[:, None, None]
        results = []
        for frames, width, children, direct in self.groups:
            child = pred[:, children, :].unsqueeze(2).expand(-1, -1, 2, -1, -1)
            available = valid[:, children, :].unsqueeze(2).expand_as(child)
            context = prefix[:, frames, None].expand(-1, -1, 2, -1)
            observed = prefix_valid[:, frames]
            context_valid = torch.stack((torch.zeros_like(observed), observed), 2)
            modes = layouts[:, frames, :, :, :width]
            rolled, composed = rollup(child, available, modes[..., 0, :], context, context_valid)
            direct_price = pred[:, direct, :]
            keep = composed & valid[:, direct, :]

            def disagreement(reference):
                residual = torch.where(keep, rolled-reference, 0)
                delta = torch.where(self.price, residual * price_factor,
                                    (residual / (1+reference.detach().abs())).asinh())
                return robust(delta).sum((0, -1))

            # A covered child only supplies extrema bounds when it does not
            # prove a full rollup. In the forming case the known 1s prefix
            # supplies a bound even if the forecast of a child crosses an edge.
            partial = modes[..., 1, :, None] & available[..., 1:3]
            highs = torch.where(partial[..., 0], child[..., 1], -torch.inf).amax(-1)
            lows = torch.where(partial[..., 1], child[..., 2], torch.inf).amin(-1)
            observed = observed_extrema[:, frames]
            observed_ok = observed_extrema_valid[:, frames]
            causal_high = torch.where(observed_ok[..., 0], observed[..., 0], -torch.inf)
            causal_low = torch.where(observed_ok[..., 1], observed[..., 1], torch.inf)
            high = torch.stack((highs[..., 0], torch.maximum(highs[..., 1], causal_high)), -1)
            low = torch.stack((lows[..., 0], torch.minimum(lows[..., 1], causal_low)), -1)
            field_ok = valid[:, direct, 1:3]
            keep_high = high.isfinite() & field_ok[..., 0] & ~keep[..., 1]
            keep_low = low.isfinite() & field_ok[..., 1] & ~keep[..., 2]
            high_violation = torch.where(keep_high, (high-direct_price[..., 1]).relu(), 0)
            low_violation = torch.where(keep_low, (direct_price[..., 2]-low).relu(), 0)
            scale = price_factor[..., 0]
            part = [keep.sum((0, -1)), (disagreement(direct_price) + disagreement(actual[:, direct, :])) / 2,
                    (keep_high.sum(0) + keep_low.sum(0)),
                    (robust(scale*high_violation) + robust(scale*low_violation)).sum(0)]
            if diagnostics:
                checked = keep[..., :4].all(-1)
                error = (rolled[..., :4]-direct_price[..., :4]).abs().sum(-1)
                part += [checked.sum(0), torch.where(checked, error, 0).sum(0)]
            results.append(torch.stack(part, -1).flatten(0, 1))
        totals = torch.cat(results)
        def average(count, total):
            return (total / count.clamp_min(1)).sum() / (count > 0).sum().clamp_min(1)
        exact = average(totals[:, 0], totals[:, 1])
        bounds = average(totals[:, 2], totals[:, 3])
        return (exact + .25 * bounds).to(outputs.dtype), totals
