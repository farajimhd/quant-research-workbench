import numpy as np
import torch

from ..v5.phase2_ar_shards.contract import BAR
from ..v5.shards.sql import clock
from .data import SECOND, align_children, physical_plan, prefixes
from .objectives import Consistency, rollup
from .batch_trials import select


def pool(closes):
    rows = np.zeros(len(closes), dtype=BAR)
    rows["end_us"] = closes
    rows["values"] = np.arange(len(closes))[:, None] + 10
    rows["valid"] = 1
    return rows


def test_forming_inputs_do_not_depend_on_future_values_or_label_availability():
    now = clock("2026-07-28", 12)
    origins = now + np.array((3, 10, 57)) * SECOND
    pools = [pool(now+np.arange(1, 125)*SECOND), pool(now+np.arange(10, 131, 10)*SECOND),
             pool(now+np.arange(60, 241, 60)*SECOND), pool([now+3600*SECOND]),
             pool([clock("2026-07-28", 16)])]
    targets = [np.tile(np.arange(n), (3, 1)) for n in (10, 6, 1, 1, 1)]
    targets[0][0] += 3
    targets[1][0] += 1
    baseline = physical_plan(pools, targets, origins)
    assert baseline[0][:, 0].tolist() == [0, -1, 5]
    assert baseline[-1][0, 0, 1, 0].sum() == 7
    assert baseline[-1][0, 1, 1, 0].sum() == 6
    changed = [x.copy() for x in pools]
    # Change 1s observations after the first as-of, and remove every available
    # coarse target at that origin. Its model inputs must be bit-identical.
    changed[0]["values"][3:] *= 99
    for f in range(1, 5):
        changed[f]["end_us"] += SECOND
    new = physical_plan(changed, [np.full_like(t, -1) for t in targets], origins)
    assert np.all(new[0][0] < 0)
    for field in (1, 2, 3):
        np.testing.assert_array_equal(new[field][0], baseline[field][0])


def test_prefix_never_fills_a_terminal_quote_invalidation_or_dense_gap():
    rows = pool(np.array((1, 2, 4, 5)) * SECOND)
    rows["valid"][2, 9] = 0
    x, valid, dense = prefixes(rows["end_us"], rows["values"], rows["valid"],
                               np.zeros((1, 4), np.int64), np.full((1, 4), 4*SECOND))
    assert x[0, 0, 3] == 12
    assert not valid[0, 0, 9] and not dense[0, 0]
    assert x[0, 0, 4] == 33


def test_alignment_rejects_short_gap_and_does_not_allocate_an_overlap():
    start, end, cut = (np.array([v, v, v]) for v in (0, 10, 3))
    starts = np.array([[3, 6], [3, 7], [2, 6]])
    ends = np.array([[6, 10], [6, 10], [6, 10]])
    mask = align_children(starts, ends, start, end, cut, np.ones(3, bool))
    np.testing.assert_array_equal(mask, [[True, True], [False, False], [False, False]])


def test_rollup_preserves_snapshot_semantics_and_trains_both_extrema():
    children = torch.tensor([[[10., 12., 9., 11., 7., 2., 10., 12., 11., 13.],
                              [11., 13., 8., 12., 5., 1., 11., 14., 12., 15.]]], requires_grad=True)
    values, mask = rollup(children, torch.ones_like(children, dtype=torch.bool), torch.ones(1, 2, dtype=torch.bool),
                          torch.zeros(1, 10), torch.zeros(1, 10, dtype=torch.bool))
    assert mask.all()
    torch.testing.assert_close(values, torch.tensor([[10., 13., 8., 12., 12., 3., 11., 14., 12., 15.]]))
    values.sum().backward()
    assert children.grad[0, 1, 1] == children.grad[0, 1, 2] == 1


def test_packed_consistency_updates_both_joined_heads_and_masks_unaligned_rows():
    outputs = torch.full((2, 23, 18), 3.).requires_grad_()
    target = outputs.detach().clone()
    valid = torch.ones_like(outputs, dtype=torch.bool)
    latest = torch.full((2, 3), 20.)
    prefix = torch.zeros(2, 4, 10)
    prefix_valid = torch.zeros_like(prefix, dtype=torch.bool)
    aligned = torch.zeros(2, 4, 2, 2, 10, dtype=torch.bool)
    aligned[0, 0, 1, 0] = True
    extrema = torch.zeros(2, 4, 2)
    observed = torch.zeros_like(extrema, dtype=torch.bool)
    with torch.no_grad():
        outputs[0, 19, 3] += .02
    loss, results = Consistency(outputs.device)(outputs, target, valid, latest, prefix,
                                                  prefix_valid, aligned, extrema, observed, diagnostics=True)
    assert results[1, 0] == 10 and results[1, 4] == 1 and results[:, 0].sum() == 10
    loss.backward()
    assert outputs.grad[0, 9, 3] != 0 and outputs.grad[0, 19, 3] != 0
    assert outputs.grad[1].count_nonzero() == 0


def test_observed_daily_extrema_impose_gradient_without_exact_coverage():
    output = torch.full((1, 23, 18), 3.).requires_grad_()
    prefixes = torch.zeros(1, 4, 10)
    extrema = torch.zeros(1, 4, 2)
    extrema[0, 3] = torch.tensor([22., 18.])
    loss, report = Consistency(output.device)(
        output, output.detach(), torch.ones_like(output, dtype=torch.bool),
        torch.full((1, 3), 20.), prefixes, prefixes.bool(),
        torch.zeros(1, 4, 2, 2, 10, dtype=torch.bool), extrema, extrema.bool(), diagnostics=True)
    assert report[:, 0].sum() == 0 and report[7, 2] == 2
    loss.backward()
    assert output.grad[0, 22, 1] < 0 and output.grad[0, 22, 2] > 0
    assert output.grad[..., 3].count_nonzero() == 0


def test_large_activity_inverse_has_finite_gradients_with_and_without_coverage():
    outputs = torch.full((2, 23, 18), 3.).requires_grad_()
    targets = outputs.detach().clone()
    valid = torch.ones_like(outputs, dtype=torch.bool)
    with torch.no_grad():
        outputs[0, 0, 4] = 125.
        outputs[1, 17, 4] = 125.
    valid[1, 17, 4] = False
    layout = torch.zeros(2, 4, 2, 2, 10, dtype=torch.bool)
    layout[0, 0, 1, 0] = True
    prefix = torch.zeros(2, 4, 10)
    extrema = torch.zeros(2, 4, 2)
    loss, _ = Consistency(outputs.device)(
        outputs, targets, valid, torch.full((2, 3), 20.), prefix, prefix.bool(),
        layout, extrema, extrema.bool())
    loss.backward()
    assert loss.isfinite() and outputs.grad.isfinite().all()
    assert outputs.grad[0, 0, 4] > 0 and outputs.grad[1, 17, 4] == 0


def test_batch_selection_protects_direction_but_prefers_speed_for_close_scores():
    def arm(score, rate, down_up):
        return dict(quality=dict(score=score, future={"1s":.9}, forming={"1m":.9},
                                 direction={"1s":55}, forming_direction={"1m":down_up}),
                    training=dict(origins_per_second=rate))
    best = arm(.9, 100, 65)
    similar = arm(.903, 200, 64.5)
    bad_direction = arm(.9, 400, 62)
    assert select([best, similar, bad_direction]) is similar
