"""Source-masked candle geometry supervision for the Phase 0 V8 follow-up."""

import torch
from torch.nn import functional as F

BODY_WEIGHT = 0.1
WICK_WEIGHT = 0.1
OHLC_WEIGHT = 0.1
LOG_BPS = 10_000
POLICY = "nonnegative-wicks-and-signed-body-log-bps-v1"


def constrain(logs):
    """Project each stream's wicks outside its own decoded open and close."""
    prices = logs.unflatten(-1, (3, 6))
    opened, high, low, close, size, count = prices.unbind(-1)
    high = torch.maximum(high, torch.maximum(opened, close))
    low = torch.minimum(low, torch.minimum(opened, close))
    return torch.stack((opened, high, low, close, size, count), -1).flatten(-2)


def parts(out, logs, valid):
    """Supervise the signed body and both unconstrained wick lengths.

    Applying the wick loss before projection gives a gradient to negative
    extensions even where the decoded high or low has hit the body boundary.
    """
    opened, high, low, close = logs.unflatten(-1, (3, 6))[..., :4].unbind(-1)
    ov, hv, lv, cv = valid.unflatten(-1, (3, 6))[..., :4].unbind(-1)
    body = ov & cv
    top, bottom = torch.maximum(opened, close), torch.minimum(opened, close)
    expected = torch.stack((opened - close, high - top, bottom - low), -1)
    keep = torch.stack((body, body & hv & (high >= top), body & lv & (low <= bottom)), -1)
    geometry = out["code"].unflatten(-1, (3, 6))[..., 1:4]
    residual = torch.where(keep, geometry - expected, 0) * LOG_BPS
    errors = F.smooth_l1_loss(residual, torch.zeros_like(residual), reduction="none")
    counts = keep.sum(0)
    means = errors.sum(0) / counts.clamp_min(1)
    active = counts > 0
    body_loss = means[:, 0].sum() / active[:, 0].sum().clamp_min(1)
    wick_loss = means[:, 1:].sum() / active[:, 1:].sum().clamp_min(1)
    d, upper, lower = geometry.unbind(-1)
    violations = torch.stack((-upper, -lower, -d.abs() - upper - lower), -1)
    checked = torch.cat((keep[..., 1:], keep[..., 1:].all(-1, keepdim=True)), -1)
    violations = torch.where(checked, violations.relu(), 0) * LOG_BPS
    penalty = F.smooth_l1_loss(violations, torch.zeros_like(violations), reduction="sum")
    return body_loss, wick_loss, penalty / checked.sum().clamp_min(1)
