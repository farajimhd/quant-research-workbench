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


def native_fields(logs):
    # Only audited composable fields are used here. Quote OHLC includes carried
    # projections, proving a different reducer from a simple OHLC rollup.
    selected = torch.stack([logs[..., field] for field in FIELDS], dim=-1)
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
    row = torch.arange(len(child), device=child.device)
    a, z = child[row, first], child[row, last]
    child_ok = (valid | ~selected[..., None]).all(1)
    high = torch.where(selected, child[..., 1], -torch.inf).amax(-1)
    low = torch.where(selected, child[..., 2], torch.inf).amin(-1)
    high = torch.where(prefix_valid[:, 1], torch.maximum(high, prefix[:, 1]), high)
    low = torch.where(prefix_valid[:, 2], torch.minimum(low, prefix[:, 2]), low)
    totals = torch.where(selected[..., None], child[..., 4:6], 0).sum(1)
    totals = totals + torch.where(prefix_valid[:, 4:6], prefix[:, 4:6], 0)
    values = torch.cat((torch.where(prefix_valid[:, 0], prefix[:, 0], a[:, 0])[:, None],
                        high[:, None], low[:, None], z[:, 3:4], totals, z[:, 6:]), -1)
    keep = torch.cat((child_ok[:, :6], valid[row, last, 6:]), -1) & selected.any(1, keepdim=True)
    return torch.where(keep, values, 0), keep


def consistency(outputs, targets, valid, latest, prefix, prefix_valid, layouts, *, diagnostics=False):
    pred, actual = native_fields(outputs), native_fields(targets)
    valid = torch.stack([valid[..., field] for field in FIELDS], -1)
    refs = torch.stack([latest[:, i] for i in (0, 0, 0, 0, 1, 2)], -1)
    result = []
    for frame, slots in enumerate(CHILD_SLOTS):
        # Reorder the forming child to the front for chronological first/last.
        order = (*slots[-1:], *slots[:-1]) if frame else slots
        columns = (len(slots)-1, *range(len(slots)-1)) if frame else tuple(range(len(slots)))
        child = torch.stack([pred[:, slot] for slot in order], 1)
        available = torch.stack([valid[:, slot] for slot in order], 1)
        for kind, slot in enumerate((STARTS[frame+1], SLOTS+frame)):
            mask = torch.stack([layouts[:, frame, kind, i] for i in columns], 1)
            context = prefix[:, frame]
            context_valid = prefix_valid[:, frame] if kind else torch.zeros_like(prefix_valid[:, frame])
            rolled, composed = rollup(child, available, mask, context, context_valid)
            keep = composed & valid[:, slot]

            def disagreement(reference):
                # Zero invalid residuals before using robust logarithmic activity
                # compression. Signed asinh preserves invalid negative forecasts.
                residual = torch.where(keep, rolled-reference, 0)
                price = torch.cat((residual[:, :4], residual[:, 6:7], residual[:, 8:9]), -1)
                quantity = torch.cat((residual[:, 4:6], residual[:, 7:8], residual[:, 9:10]), -1)
                normalizer = torch.cat((reference[:, 4:6], reference[:, 7:8], reference[:, 9:10]), -1)
                return (robust(1000 * price / refs.clamp_min(1e-12)).sum()
                        + robust((quantity / (1+normalizer.detach().abs())).asinh()).sum())

            count = keep.sum()
            row = [count, (disagreement(pred[:, slot]) + disagreement(actual[:, slot])) / 2]
            if diagnostics:
                checked = keep[:, :4]
                row += [checked[:, 3].sum(), torch.where(checked, (rolled[:, :4]-pred[:, slot, :4]).abs(), 0).sum()]
            result.append(torch.stack(row))
    totals = torch.stack(result)
    count = totals[:, 0]
    loss = (totals[:, 1] / count.clamp_min(1)).sum() / (count > 0).sum().clamp_min(1)
    return loss, totals
