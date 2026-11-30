from types import SimpleNamespace

import torch

from ..phase2_v5.model import Forecast, SLOTS
from ..phase2_v5.objectives import LossWeights, structural_terms
from .close_trials import QuoteForecast, close_totals, quote_context
from .consistency import loss, sums
from .model import BarForecast
from .relative_targets import RelativeReadout, output_layout


def test_midpoint_uses_completed_valid_quotes_or_trade_fallback():
    raw = torch.full((4, 18), 100.)
    raw[:, 9] = torch.tensor([98., 101., 98., 100.])
    raw[:, 15] = torch.tensor([100., 100., 100., 100.])
    valid = torch.ones_like(raw, dtype=torch.bool)
    valid[2, 15] = False
    mid, observed, features = quote_context(raw, valid)
    assert mid.tolist() == [99., 100., 100., 100.]
    assert observed.tolist() == [True, False, False, True]
    assert features[0, 0] < 0 and features[0, 1] > 0
    torch.testing.assert_close(features[1:3], torch.zeros_like(features[1:3]))
    assert features[3].tolist() == [0., 0., 1.]


def test_quote_projection_preserves_parent_at_initialization():
    base, variant = BarForecast(Forecast()), QuoteForecast(Forecast())
    parent = base.state_dict()
    assert list(variant.state_dict()) == [*parent, "quote_projection.weight"]
    variant.load_state_dict({**parent, "quote_projection.weight": variant.quote_projection.weight})
    bank, ends = torch.randn(128, 32), torch.randint(63, 128, (4, 5))
    quote = torch.randn(4, 3)
    after = variant((bank, ends, quote))
    torch.testing.assert_close(base((bank, ends)), after, atol=0, rtol=0)
    after.sum().backward()
    assert variant.quote_projection.weight.grad.abs().sum() > 0


def test_anchor_changes_only_h01_trade_and_geometry_keeps_values_but_isolates_close():
    readout = RelativeReadout(SimpleNamespace(mean=torch.zeros(18), scale=torch.ones(18)),
                             output_layout("raw-ratio", "coord-ratio"))
    values = torch.full((2, SLOTS, 18), 4.)
    valid = torch.ones_like(values, dtype=torch.bool)
    norm = torch.zeros_like(values, requires_grad=True)
    code = torch.full_like(values, .002, requires_grad=True)
    out = dict(normalized=norm, code=code)
    normal = readout.decode(out, values, valid)
    shifted = readout.decode(out, values, valid, midpoint_log=torch.full((2,), 3.9))
    torch.testing.assert_close(shifted["logs"][:, 0, :4], normal["logs"][:, 0, :4] - .1)
    torch.testing.assert_close(shifted["logs"][:, 0, 4:], normal["logs"][:, 0, 4:])
    torch.testing.assert_close(shifted["logs"][:, 1:], normal["logs"][:, 1:])
    separated = readout.decode(out, values, valid, separate_close=True)
    torch.testing.assert_close(separated["logs"], normal["logs"], rtol=0, atol=0)
    geometry = separated["logs"][:, 0, :3].sum()
    grad, shape_grad = torch.autograd.grad(geometry, (norm, code), retain_graph=True)
    assert (grad[:, 0, 0] == 0).all() and shape_grad[:, 0, 1:4].abs().sum() > 0
    own = torch.autograd.grad(separated["logs"][:, 0, 3].sum(), norm, retain_graph=True)[0]
    assert (own[:, 0, 0] > 0).all()
    matched = torch.ones((2, 2), dtype=torch.bool)
    cross = loss(sums(separated["logs"], values, valid, matched))
    assert (torch.autograd.grad(cross, norm, retain_graph=True)[0][:, 0, 0] == 0).all()
    readout.add_coordinate_error(separated, values, valid)
    weights = LossWeights(ohlc=.1, range=.1)
    _, candle_range, ohlc, _ = structural_terms(separated, values, valid, None, weights, separated["encoded_targets"])
    assert (torch.autograd.grad(candle_range+ohlc, norm)[0][:, 0, 0] == 0).all()


def test_midpoint_metrics_use_identical_rows_and_split_by_actual_target_clock():
    last = torch.full((4,), 100., dtype=torch.float64)
    metadata = torch.tensor([[0.,99.98,1,1], [0.,100.03,1,0], [0.,0.,0,1], [0.,98.,1,1]],
                            dtype=torch.float64)
    target = torch.tensor([99.97,100.03,100.005,100.02], dtype=torch.float64)
    forecast = torch.tensor([99.98,99.97,100.001,100.05], dtype=torch.float64)
    valid = torch.tensor([True, True, True, False])
    totals = close_totals(forecast, target, last, valid, metadata)
    assert totals[:, 0].tolist() == [3, 2, 1]
    assert totals[0, 1] == 2
    torch.testing.assert_close(totals[0, 3], torch.tensor(.015, dtype=torch.float64))
    assert totals[0, 5:12].tolist() == [1., 1., 1., 0., 1., 1., 1.]
