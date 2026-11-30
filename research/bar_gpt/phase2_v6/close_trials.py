"""Causal quote references and isolated trade-close supervision for V6 trials."""
import torch
from torch import nn

from .data import ConsistencySession
from .model import BarForecast
from .relative_targets import RelativeEvaluation, RelativeGradients


def quote_context(raw, valid):
    """Compute a safe midpoint and bps inputs from one completed 1s bar."""
    trade, bid, ask = raw[:, [3, 9, 15]].double().unbind(-1)
    trade_valid, bid_valid, ask_valid = valid[:, [3, 9, 15]].unbind(-1)
    known = trade_valid & trade.isfinite() & (trade > 0)
    quoted = known & bid_valid & ask_valid & bid.isfinite() & ask.isfinite() & (bid > 0) & (ask >= bid)
    safe_trade = torch.where(known, trade, 1.)
    mid = torch.where(quoted, .5 * (bid + ask), safe_trade)
    gap_bps = (mid - safe_trade) / safe_trade * 10000
    spread_bps = torch.where(quoted, (ask - bid) / safe_trade * 10000, 0.)
    # Compress tails smoothly. Keep small signed gaps and zero spread distinct
    # from a missing or crossed quote through the explicit validity flag.
    features = torch.stack((gap_bps.asinh(), spread_bps.asinh(), quoted), -1).float()
    return mid, quoted, features


class QuoteSession(ConsistencySession):
    def __init__(self, session, teacher, token_batch, device, *, midpoint, metrics=True, **options):
        super().__init__(session, teacher, token_batch, device, metrics=metrics, **options)
        raw, _, valid, _ = self.targets[0]
        ends = self.rows[:, 0]
        mid, quoted, features = quote_context(raw[ends], valid[ends])
        self.quote_features = features if midpoint else None
        if metrics:
            target = session.targets[0][:, 0]
            clocks = session.pools[0]["end_us"]
            exact = (target >= 0) & (clocks[target.clip(min=0)] - session.origins == 1_000_000)
            exact = torch.as_tensor(exact, device=device)
        else:
            exact = torch.zeros_like(quoted)
        self.quote_metadata = torch.stack((mid.log(), mid, quoted, exact), -1)
        self.extra_stream_tensors = ((self.quote_metadata, features) if midpoint
                                     else (self.quote_metadata,))

    def batch(self, indices, *, metrics=False, window_buffer=None):
        inputs, logs, valid, evidence = super().batch(indices, metrics=metrics, window_buffer=window_buffer)
        if self.quote_features is not None:
            inputs = (*inputs, self.quote_features[indices])
        return inputs, logs, valid, evidence

    def forecast_anchors(self, indices):
        return (*super().forecast_anchors(indices), self.quote_metadata[indices])


class QuoteForecast(BarForecast):
    """Start with the parent's representations and learn a quote input projection."""
    def __init__(self, parent):
        super().__init__(parent)
        self.quote_projection = nn.Linear(3, 64, bias=False)
        nn.init.zeros_(self.quote_projection.weight)

    def summaries(self, inputs):
        bank, endpoints, quote = inputs
        summaries = super().summaries((bank, endpoints))
        first = summaries[:, :1] + self.quote_projection(quote)[:, None]
        return torch.cat((first, summaries[:, 1:]), dim=1)


class CloseTrialGradients(RelativeGradients):
    def objective(self, forecast, logs, valid, anchors):
        # Quote metadata is read by the forecaster. Structural direction uses
        # the original, observed trade close and exact interval mask.
        return super().objective(forecast, logs, valid, (*anchors[:2], anchors[-1]))


FIELDS = ("pairs", "valid_quotes", "model_mae", "midpoint_mae", "last_close_mae",
          "actual_down", "actual_up", "model_down_recall_pct", "model_up_recall_pct",
          "midpoint_down_recall_pct", "midpoint_up_recall_pct", "model_flat_pct")
SCOPES = ("all", "exact_1s", "later_observed")


class CloseTrialEvaluation(RelativeEvaluation):
    def __init__(self, model, teacher, args):
        super().__init__(model, teacher, args)
        self.close_totals = torch.zeros((len(SCOPES), len(FIELDS)), device="cuda", dtype=torch.float64)

    def reset(self):
        super().reset()
        self.close_totals.zero_()

    def compute(self, inputs, logs, valid, raw, last, last_valid, *anchors):
        out = self.forecast(inputs, anchors)
        detail = self.stats.add(out, valid, (raw, last, last_valid))
        self.close_totals.add_(close_totals(out["logs"][:, 0, 3].double().exp(), raw[:, 0, 3],
                                          last[:, 0, 0], valid[:, 0, 3] & last_valid[:, 0, 0],
                                          anchors[2]))
        losses = self.objective(out, logs, valid, (*anchors[:2], anchors[-1]))
        return (*losses, detail) if getattr(self.args, "forecast_evidence", False) else losses

    def result(self, count):
        report = super().result(count)
        for scope, totals in zip(SCOPES, self.close_totals.tolist()):
            n, quotes, model, mid, last, down, up, md, mu, bd, bu, flat = totals
            row = (int(n), int(quotes), model/max(n, 1), mid/max(n, 1), last/max(n, 1), int(down), int(up),
                   100*md/max(down, 1), 100*mu/max(up, 1), 100*bd/max(down, 1), 100*bu/max(up, 1),
                   100*flat/max(n, 1))
            report.update({f"close_trial/{scope}/{key}": value for key, value in zip(FIELDS, row)})
        return report


def close_totals(predicted, actual, last, valid, metadata):
    _, midpoint, quoted, exact = metadata.unbind(-1)
    valid = valid & (last > 0)
    # Score the same native-price rows and use last trade as the move
    # reference for both forecasts, even when the decoder uses the midpoint.
    midpoint = torch.where(quoted.bool(), midpoint, last).double()
    actual, last = actual.double(), last.double()
    width = last * .0001
    move, prediction, baseline = actual - last, predicted - last, midpoint - last
    down, up = move < -width, move > width
    pd, pu = prediction < -width, prediction > width
    bd, bu = baseline < -width, baseline > width
    fields = torch.stack((torch.ones_like(valid), quoted.bool(), (predicted-actual).abs(),
                          (midpoint-actual).abs(), move.abs(), down, up, down & pd, up & pu,
                          down & bd, up & bu, ~(pd | pu)))
    masks = torch.stack((valid, valid & exact.bool(), valid & ~exact.bool()))
    return torch.where(masks[:, None], fields[None], 0).sum(-1)
