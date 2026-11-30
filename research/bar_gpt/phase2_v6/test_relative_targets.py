from types import SimpleNamespace
from pathlib import Path

import torch
from torch import nn

from ..phase0_v7.transforms import coordinates, decode
from ..phase2_v2.train import load_checkpoint, save_checkpoint
from ..phase2_v5.metrics import Metrics
from ..phase2_v5.model import Forecast, HORIZONS, SLOTS, objective
from ..phase2_v5.schedule import cosine_by_pass
from .model import BarForecast
from .relative_targets import LINK_CENTER, PRICE, RelativeReadout, center_readout, output_layout


def test_all_relative_transforms_round_trip_with_zero_and_missing_anchors():
    teacher = SimpleNamespace(mean=torch.zeros(27), scale=torch.ones(27))
    valid = torch.ones((2, SLOTS, 18), dtype=torch.bool)
    valid[1, :, 9:10] = False
    anchor_logs = torch.zeros_like(valid, dtype=torch.float32)
    anchor_logs[0, :, :4] = -3.0
    anchor_logs[0, :, 4] = 1.0
    target_logs = anchor_logs + .02
    y_valid = torch.ones_like(valid)
    target, _ = coordinates(target_logs, y_valid)
    for mode in ("raw-ratio", "log-ratio", "coord-ratio"):
        layout = output_layout(mode, mode, "absolute" if mode=="raw-ratio" else mode)
        readout = RelativeReadout(teacher, layout)
        anchor, divisor, observed, near_zero = readout.reference(anchor_logs, valid)
        assert not observed[1, :, 6].any()
        if mode == "coord-ratio":
            assert near_zero[1, :, 0].all()
        delta = (target-anchor) / divisor
        # Invert the positive link to reproduce an arbitrary raw ratio.
        raw_logits = torch.log(torch.expm1((target-anchor).exp())) - LINK_CENTER
        head = torch.where(readout.raw_ratio, raw_logits, delta) / readout.units
        head.requires_grad_()
        output = readout.decode(dict(normalized=head, code=target), anchor_logs, valid)
        torch.testing.assert_close(output["logs"], decode(target), atol=2e-6, rtol=0)
        readout.add_coordinate_error(output, target_logs, y_valid)
        output["relative_coordinate_error"].sum().backward()
        assert head.grad.isfinite().all()


def test_projection_centers_only_repurposed_coordinate_weights():
    torch.manual_seed(2)
    model = BarForecast(Forecast())
    teacher = SimpleNamespace(decoder=nn.Linear(32, 18))
    context = torch.randn(4, 128)
    before = teacher.decoder(model.head.heads(context).view(4, SLOTS, 32))
    center_readout(model, teacher, output_layout("log-ratio", "absolute"))
    after = teacher.decoder(model.head.heads(context).view(4, SLOTS, 32))
    keep = [index for index in range(18) if index not in PRICE]
    torch.testing.assert_close(after[..., keep], before[..., keep], atol=1e-6, rtol=1e-5)
    torch.testing.assert_close(after[..., list(PRICE)], torch.zeros_like(after[..., list(PRICE)]), atol=1e-6, rtol=0)


def test_cosine_training_starts_and_ends_at_requested_rates():
    rates = [cosine_by_pass(1e-6, 1e-5, index, 20) for index in range(20)]
    assert rates[0] == 1e-6 and rates[-1] == 1e-5
    assert all(previous < current for previous, current in zip(rates, rates[1:]))


def test_frame_loss_logging_and_scaling_preserve_unrelated_gradients():
    decoder = SimpleNamespace(config=SimpleNamespace(price_factor=1000.),
                              mean=torch.zeros(18), scale=torch.ones(18))
    target = torch.zeros(2, SLOTS, 18)
    valid = torch.ones_like(target, dtype=torch.bool)
    prediction = torch.full_like(target, .01, requires_grad=True)
    out = dict(logs=prediction, code=prediction, normalized=prediction)
    before = objective(decoder, out, target, valid)
    recorded = dict(out, frame_losses=None)
    baseline = objective(decoder, recorded, target, valid)
    torch.testing.assert_close(before, baseline, rtol=0, atol=0)
    torch.testing.assert_close(recorded["frame_losses"].mean(), before.detach())
    scales = torch.ones(SLOTS, 18)
    scales[-1, [j for j in range(18) if j % 6 < 4]] = .1
    scaled = dict(out, frame_losses=None, price_loss_scales=scales)
    after = objective(decoder, scaled, target, valid)
    assert after < before
    torch.testing.assert_close(recorded["frame_losses"][:-1], scaled["frame_losses"][:-1])
    g0 = torch.autograd.grad(before, prediction)[0]
    g1 = torch.autograd.grad(after, prediction)[0]
    torch.testing.assert_close(g0[:, :sum(HORIZONS[:-1])], g1[:, :-1], rtol=0, atol=0)
    torch.testing.assert_close(g0[:, -1, 4:6], g1[:, -1, 4:6], rtol=0, atol=0)
    assert (g1[:, -1, :4].abs() < g0[:, -1, :4].abs()).all()


def test_one_bp_deadband_classifies_both_sides_and_ignores_graph_padding():
    actual = torch.full((5, SLOTS, 18), 100., dtype=torch.float64)
    actual[:, :, 3] = torch.tensor([99.98, 100.005, 100.02, 99.997, 100.04], dtype=actual.dtype)[:, None]
    predictions = actual.clone()
    predictions[:, :, 3] = torch.tensor([99.98, 99.995, 99.98, 100.004, 100.04], dtype=actual.dtype)[:, None]
    anchor = torch.full((5, SLOTS, 3), 100., dtype=actual.dtype)
    valid = torch.ones_like(actual, dtype=torch.bool)
    valid[-1] = False
    prediction_logs = predictions.log()
    prediction_logs[..., [4,5,10,11,16,17]] = predictions[..., [4,5,10,11,16,17]].log1p()
    stats = Metrics("cpu")
    stats.add({"logs": prediction_logs}, valid, (actual, anchor, torch.ones_like(anchor, dtype=torch.bool)))
    report = stats.result()
    name = "1s/h01/trade/from_last_1bp/"
    assert [report[name+side+"_count"] for side in ("down", "flat", "up")] == [1, 2, 1]
    assert [report[name+side+"_recall_pct"] for side in ("down", "flat", "up")] == [100., 100., 0.]
    assert report[name+"predicted_flat_pct"] == 50.
    assert report["1s/h01/trade/from_last/accuracy_pct"] == 25.


def test_rolling_checkpoint_retries_a_transient_windows_reader_lock(tmp_path, monkeypatch):
    checkpoint = tmp_path/"checkpoint_last.pt"
    state = dict(model={"test": torch.ones(1)}, optimizer={"state": {}},
                 contract={"version": "temp"}, step=5, cursor=(0, 5))
    replace = Path.replace
    attempts = 0

    def transient_lock(path, target):
        nonlocal attempts
        if target == checkpoint:
            attempts += 1
            if attempts == 1:
                error = PermissionError("Temporary reader lock")
                error.winerror = 5
                raise error
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", transient_lock)
    save_checkpoint(checkpoint, state)
    assert attempts == 2 and load_checkpoint(checkpoint, state["contract"])["step"] == 5
