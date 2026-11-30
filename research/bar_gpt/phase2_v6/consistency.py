"""Trade OHLC consistency for forecasts covering identical stored intervals."""
import numpy as np
import torch
from torch.nn import functional as F


PAIRS = ("1s_to_10s", "10s_to_1m")
SLOTS = ((slice(0, 10), 10), (slice(10, 16), 16))


def interval_matches(pools, targets):
    """Detect exact tiling from shard clocks, including sparse and missing bars."""
    matches = []
    for frame, step in enumerate((1_000_000, 10_000_000)):
        fine, coarse = targets[frame], targets[frame + 1][:, 0]
        fine_close = pools[frame]["end_us"][fine.clip(min=0)]
        coarse_close = pools[frame + 1]["end_us"][coarse.clip(min=0)]
        offsets = step * np.arange(1 - fine.shape[1], 1)
        matches.append((coarse >= 0) & ((fine >= 0) & (fine_close == coarse_close[:, None] + offsets)).all(1))
    return np.stack(matches, axis=1)


def rollup(candles):
    """Roll up log prices. Monotonic log preserves extrema and needs no inverse."""
    return torch.stack((candles[:, 0, 0], candles[..., 1].amax(1),
                        candles[..., 2].amin(1), candles[:, -1, 3]), dim=-1)


def sums(predicted, target, valid, matched, *, diagnostics=False):
    """Return valid counts and robust losses, plus error totals during evaluation."""
    result = []
    for index, (fine, coarse) in enumerate(SLOTS):
        present = matched[:, index] & valid[:, fine, :4].all((1, 2)) & valid[:, coarse, :4].all(1)
        # Mask before extrema and residuals. Missing labels and CUDA graph padding
        # contribute neither gradients nor counts.
        mask = present[:, None]
        rolled = rollup(torch.where(mask[:, None, :], predicted[:, fine, :4], 0))
        direct = torch.where(mask, predicted[:, coarse, :4], 0)
        observed = torch.where(mask, target[:, coarse, :4], 0)
        disagreement = rolled - direct
        error = rolled - observed
        agreement_loss = F.smooth_l1_loss(disagreement / .001, torch.zeros_like(disagreement), reduction="sum")
        target_loss = F.smooth_l1_loss(error / .001, torch.zeros_like(error), reduction="sum")
        totals = [present.sum().to(predicted.dtype), (agreement_loss + target_loss) / 8]
        if diagnostics:
            source = rollup(torch.where(mask[:, None, :], target[:, fine, :4], 0))
            totals.extend(residual.abs().sum() * 2500 for residual in
                          (disagreement, error, source - observed))
        result.append(torch.stack(totals))
    return torch.stack(result)


def loss(totals):
    counts = totals[:, 0]
    return (totals[:, 1] / counts.clamp_min(1)).sum() / (counts > 0).sum().clamp_min(1)


def metrics(totals, origins):
    report = {}
    for name, (count, _, disagreement, target, source) in zip(PAIRS, totals.tolist()):
        prefix = f"consistency/{name}/"
        report[prefix + "aligned_valid_origins"] = int(count)
        report[prefix + "coverage_pct"] = 100 * count / origins
        if count:
            report[prefix + "head_disagreement_log_bps"] = disagreement / count
            report[prefix + "rollup_target_mae_log_bps"] = target / count
            report[prefix + "source_rollup_mae_log_bps"] = source / count
    return report
