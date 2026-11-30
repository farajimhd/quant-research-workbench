import numpy as np
import torch

from ..phase2_v5.run_train import graph_buffers, stage_graph_batch
from .consistency import interval_matches, loss, rollup, sums


def test_exact_intervals_reject_shifted_gapped_and_missing_targets():
    pools = [np.array([(x * 1_000_000,) for x in range(step, 121, step)],
                      dtype=[("end_us", "i8")]) for step in (1, 10, 60)]
    targets = [np.tile(np.arange(10), (4, 1)), np.tile(np.arange(6), (4, 1)), np.zeros((4, 1), int)]
    targets[0][1] += 1
    targets[0][2, 2] = 3
    targets[1][3, -1] = -1
    np.testing.assert_array_equal(interval_matches(pools, targets),
                                  [[True, True], [False, True], [False, True], [True, False]])


def test_rollup_uses_correct_ohlc_and_propagates_only_eligible_gradients():
    prediction = torch.zeros((4, 19, 18), requires_grad=True)
    target = torch.zeros_like(prediction)
    target[0, 10, :4] = -.002
    valid = torch.ones_like(prediction, dtype=torch.bool)
    valid[2, 5, 2] = False
    mask = torch.tensor([[True, False], [False, True], [True, False], [False, False]])
    with torch.no_grad():
        prediction[0, 0, 0] = .001
        prediction[0, 3, 1] = .005
        prediction[0, 6, 2] = -.003
        prediction[0, 9, 3] = .002
        prediction[1, 16, :4] = .001
        prediction[3] = float("nan")
    torch.testing.assert_close(rollup(prediction[:1, :10, :4]),
                               torch.tensor([[.001, .005, -.003, .002]]))
    totals = sums(prediction, target, valid, mask, diagnostics=True)
    assert totals[:, 0].tolist() == [1, 1]
    loss(totals).backward()
    assert prediction.grad.isfinite().all()
    assert prediction.grad[0, :10, :4].abs().sum() > 0
    assert prediction.grad[1, 16, :4].abs().sum() > 0
    assert not prediction.grad[2:].any()
    assert not prediction.grad[..., 4:].any()


def test_graph_tail_clears_old_alignment_and_source_validity():
    arguments = (torch.ones((2, 1)), torch.ones((2, 19, 18), dtype=torch.bool),
                 torch.ones((2, 2), dtype=torch.bool))
    buffers = graph_buffers(arguments, 3)
    stage_graph_batch(buffers, arguments, 2)
    stage_graph_batch(buffers, tuple(value[:1] for value in arguments), 1)
    for mask in buffers[1:]:
        assert mask[0].all() and not mask[1:].any()
