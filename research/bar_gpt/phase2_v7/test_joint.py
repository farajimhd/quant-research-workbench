from copy import deepcopy

import numpy as np
import torch

from ..phase0_v7.test_model import parameters
from ..phase0_v7.transforms import coordinates, decode
from ..phase1_v29.model import Autoencoder
from ..phase2_v5.data import Session, log_grid
from ..phase2_v5.model import Forecast, HORIZONS
from ..phase2_v5.objectives import LossWeights
from ..phase2_v6.close_trials import QuoteForecast, QuoteSession
from ..v5.phase2_ar_shards.contract import BAR, FRAMES
from .data import JointSession
from .model import JointForecast, context_delta, objective, raw_reference
from .target_only import TargetReadout, TargetSession


def test_cached_coordinate_translation_matches_direct_valid_inputs_and_round_trip():
    gen = torch.Generator().manual_seed(61)
    raw = torch.rand(13, 18, generator=gen) * 1000
    raw[0, [4, 5, 10, 11, 16, 17]] = 0
    raw[1, :4] = .05
    raw[2, 6:10] = 100000
    valid = torch.rand(13, 18, generator=gen) > .23
    logs = log_grid(raw, valid)
    anchors = torch.linspace(-1, 4, 7).repeat(len(raw), 1)
    absolute, _ = coordinates(logs, valid)
    ref = raw_reference(anchors)
    expected, observed = coordinates(logs - ref, valid)
    shifted = absolute - context_delta(anchors, valid)
    torch.testing.assert_close(shifted[observed], expected[observed], atol=3e-6, rtol=0)
    torch.testing.assert_close((decode(shifted) + ref)[valid], logs[valid], atol=3e-6, rtol=0)


def test_joint_graph_preserves_causality_and_deduplicated_gradient():
    torch.manual_seed(3)
    teacher = Autoencoder(parameters())
    initial = QuoteForecast(Forecast()).state_dict()
    pools = []
    for frame, width in zip(FRAMES, HORIZONS):
        pool = np.zeros(91, dtype=BAR)
        pool["end_us"] = 1_700_000_000_000_000+np.arange(len(pool))*frame
        pool["values"] = 1 + np.arange(len(pool))[:, None] + np.arange(18)/30
        pool["valid"] = 1
        pools.append(pool)
    ends = np.tile(np.array([[70], [70], [71]]), (1, 5))
    labels = [ends[:, f:f+1] + np.arange(1, width+1) for f, width in enumerate(HORIZONS)]
    source = Session(pools, ends, labels, pools[0]["end_us"][ends[:, 0]], "fixture", 0)
    session = JointSession(source, teacher, 8192, "cpu", price="local", activity="local")
    ids = torch.arange(3)
    inputs, logs, valid, evidence = session.batch(ids, metrics=True)
    anchors = (*session.forecast_anchors(ids), session.consistency_mask(ids))
    model = JointForecast(teacher, initial)
    other = deepcopy(model)
    left, right = model(inputs), other((*inputs[:-1], False))
    torch.testing.assert_close(left["logs"], right["logs"], atol=2e-6, rtol=1e-6)
    weights = LossWeights(.65, .35, .1, .1, .1, .1, anchored_direction=True)
    for network, forecast in ((model, left), (other, right)):
        loss = objective(network, forecast, logs, valid, anchors, weights, .05)
        loss.backward()
        assert loss.isfinite()
    for layer in (model.teacher.stem, model.teacher.blocks, model.teacher.readout, model.teacher.decoder,
                  model.net.temporal, model.net.head):
        assert any(p.grad is not None and p.grad.abs().sum() > 0 for p in layer.parameters())
    for a,b in zip(model.parameters(), other.parameters()):
        if a.grad is not None:
            torch.testing.assert_close(a.grad, b.grad, atol=2e-4, rtol=2e-4)
    for pool in pools:
        pool["values"][72:] *= 80
    future = JointSession(source, teacher, 8192, "cpu", price="local", activity="local")
    torch.testing.assert_close(model(future.batch(ids)[0])["logs"], left["logs"], atol=0, rtol=0)


def test_target_anchors_leave_v6_cache_identical_and_decode_from_completed_levels():
    teacher = Autoencoder(parameters()).eval().requires_grad_(False)
    pools = []
    for f, frame in enumerate(FRAMES):
        pool = np.zeros(91, dtype=BAR)
        pool["end_us"] = 1_700_000_000_000_000 + np.arange(len(pool))*frame
        pool["values"] = 20 + f*8 + np.arange(len(pool))[:, None]
        pool["valid"] = 1
        pools.append(pool)
    ends = np.full((2, 5), 70)
    labels = [ends[:, f:f+1] + np.arange(1, width+1) for f, width in enumerate(HORIZONS)]
    source = Session(pools, ends, labels, pools[0]["end_us"][ends[:, 0]], "fixture", 0)
    ids = torch.arange(len(ends))
    ref = QuoteSession(source,teacher,8192,"cpu",midpoint=True,loss_anchors=True)
    changed = TargetSession(source,teacher,8192,"cpu",price="shared",activity="local",loss_anchors=True)
    for left,right in zip(ref.batch(ids)[0],changed.batch(ids)[0]):
        torch.testing.assert_close(left,right,atol=0,rtol=0)
    a,v,meta,anchors,valid = changed.forecast_anchors(ids)
    code = TargetReadout(teacher)
    output = code.decode(torch.zeros_like(a),anchors,valid)["logs"]
    torch.testing.assert_close(output[..., 3], a[:, :1, 3].expand_as(output[..., 3]))
    torch.testing.assert_close(output[..., 4], a[..., 4])
    for pool in pools:
        pool["values"][71:] *= 30
    future = TargetSession(source,teacher,8192,"cpu",price="shared",activity="local",loss_anchors=True)
    torch.testing.assert_close(future.forecast_anchors(ids)[3],anchors,atol=0,rtol=0)
