"""Train the exact V6 bar encoding path with its calibrated readout frozen."""
import torch
from torch.nn import functional as F

from ..phase0_v7.objectives import loss_factors
from ..phase0_v7.transforms import coordinates
from . import geometry


def enable_bar_encoder(teacher):
    teacher.requires_grad_(False)
    for module in (teacher.stem, teacher.blocks, teacher.readout):
        module.requires_grad_(True)
    return teacher


def reconstruct(teacher, features, *, bf16=False, candle_geometry=False):
    """Encode each bar independently, with FP32 coordinate readout."""
    values = features.flatten(1)
    with torch.autocast(values.device.type, torch.bfloat16, enabled=bf16):
        latent = teacher.readout(teacher.blocks(teacher.stem(values).float()))
    out = teacher.decode(latent.float())
    if candle_geometry:
        out["logs"] = geometry.constrain(out["logs"])
    out["embedding"] = latent.float()
    return out


def loss(teacher, out, logs, valid, *, candle_geometry=False):
    """Use all source-valid fields, including raw trade count."""
    target = torch.where(valid, logs, out["logs"].detach())
    factors = loss_factors(teacher.config.price_factor, logs.device, logs.dtype)
    residual = (out["logs"] - target) * factors
    element = F.smooth_l1_loss(residual, torch.zeros_like(residual), reduction="none")
    count = valid.sum(0).view(3, 6)
    per_field = (element.sum(0).view(3, 6) / count.clamp_min(1))
    present = count > 0
    price = per_field[:, :4].sum() / present[:, :4].sum().clamp_min(1)
    activity = per_field[:, 4:].sum() / present[:, 4:].sum().clamp_min(1)
    code, observed = coordinates(torch.where(valid, logs, 0.), valid)
    expected = (code - teacher.mean[:18]) / teacher.scale[:18]
    error = torch.where(observed, out["normalized"] - expected, 0.)
    coord = F.smooth_l1_loss(error, torch.zeros_like(error), reduction="sum") / observed.sum().clamp_min(1)
    value = .5*(price + activity) + .1*coord
    components = (price, activity, coord)
    if candle_geometry:
        body, wick, ohlc = geometry.parts(out, logs, valid)
        value += geometry.BODY_WEIGHT * body + geometry.WICK_WEIGHT * wick + geometry.OHLC_WEIGHT * ohlc
        components += (body, wick, ohlc)
    return value, components
