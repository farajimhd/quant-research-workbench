import torch

from .geometry import constrain, parts


def test_candle_geometry_keeps_body_and_trains_negative_wicks():
    logs = torch.tensor([[4., 3., 6., 5., 7., 8.]]).repeat(1, 3)
    projected = constrain(logs).unflatten(-1, (3, 6))
    torch.testing.assert_close(projected, torch.tensor([[[4., 5., 4., 5., 7., 8.]]]).repeat(1, 3, 1))

    target = torch.tensor([[4., 5., 4., 5., 7., 8.]]).repeat(1, 3)
    code = torch.tensor([[5., -.8, -.1, -.2, 7., 8.]]).repeat(1, 3).requires_grad_()
    body, wick, ohlc = parts({"code": code}, target, torch.ones_like(target, dtype=torch.bool))
    assert min(body, wick, ohlc) > 0
    ohlc.backward()
    assert (code.grad.unflatten(-1, (3, 6))[..., 2:4] < 0).all()


def test_unobserved_open_does_not_supervise_body_or_wicks():
    valid = torch.ones((1, 18), dtype=torch.bool)
    valid[:, ::6] = False
    target = torch.where(valid, 1., float("nan"))
    code = torch.full((1, 18), -1., requires_grad=True)
    losses = parts({"code": code}, target, valid)
    torch.testing.assert_close(torch.stack(losses), torch.zeros(3))
    sum(losses).backward()
    torch.testing.assert_close(code.grad, torch.zeros_like(code))
