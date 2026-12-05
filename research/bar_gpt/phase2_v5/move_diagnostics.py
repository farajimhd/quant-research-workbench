"""Shared signed-move and starting-price buckets for forecast diagnostics."""
import math
import json

import numpy as np
import torch

from .model import HORIZONS, NAMES, SLOTS
from ..v5.shards.contract import digest, write_json

MOVE_EDGES = (.01, .05, .10, .25, .50, 1., 2.)
PRICE_EDGES = (1., 5., 20., 100.)
CENTER = len(MOVE_EDGES)
MOVES = 2 * CENTER + 1
PRICES = len(PRICE_EDGES) + 1
SLOT_NAMES = tuple(f"{frame}/h{j:02d}" for frame, width in zip(NAMES, HORIZONS)
                   for j in range(1, width + 1))
GROUPING = dict(version=1, move_edges_pct=MOVE_EDGES, price_edges=PRICE_EDGES,
                anchor="last valid trade close inside causal 64-bar context", slots=SLOT_NAMES)
MOVE_LABELS = ("<−2%", "−2 to −1%", "−1 to −0.5%", "−0.5 to −0.25%", "−0.25 to −0.10%",
               "−0.10 to −0.05%", "−0.05 to −0.01%", "±0.01%",
               "+0.01 to +0.05%", "+0.05 to +0.10%", "+0.10 to +0.25%", "+0.25 to +0.5%",
               "+0.5 to +1%", "+1 to +2%", ">+2%")

MOVE_EDGES_BPS = (1, 5, 10, 25, 50, 100, 200, 500, 1000, 2000, 5000)
PRICE_EDGES_V2 = (*PRICE_EDGES, 250., 500., 1000.)
PRICE_LABELS_V2 = ("<$1", "$1–<5", "$5–<20", "$20–<100", "$100–<250",
                   "$250–<500", "$500–<1,000", "$1,000+")
DOLLAR_EDGES = (.01, .05, .25, 1., 5.)
GROUPING_V2 = dict(version=2, move_edges_bps=MOVE_EDGES_BPS, price_edges=PRICE_EDGES_V2,
                   dollar_edges=DOLLAR_EDGES, anchor=GROUPING["anchor"], slots=SLOT_NAMES)
FINE_V2 = "fine_move_v2"


def signed_labels(edges):
    labels = ["0", *(f"{edge:,}" if isinstance(edge, int) else edge for edge in edges)]
    pairs = list(zip(labels, labels[1:]))
    return (f"<−{labels[-1]}", *(f"−{hi} to −{lo}" for lo, hi in reversed(pairs)),
            "Exact flat", *(f"+{lo} to +{hi}" for lo, hi in pairs), f">+{labels[-1]}")


MOVE_LABELS_V2 = signed_labels(MOVE_EDGES_BPS)
DOLLAR_LABELS = signed_labels(("0.01", "0.05", "0.25", "1", "5"))


def session_target_counts(session, *, version=1, latest_1s=False):
    """Count already-loaded eligible origins using the forecast metric's anchor rules."""
    price_edges = PRICE_EDGES_V2 if version == 2 else PRICE_EDGES
    edges = MOVE_EDGES_BPS if version == 2 else MOVE_EDGES
    center = len(edges) + (version == 2)
    prices, moves = len(price_edges) + 1, 2 * center + 1
    counts = np.zeros((SLOTS, prices, moves), dtype=np.int64)
    exact = np.zeros((SLOTS, prices), dtype=np.int64)
    if not len(session.origins):
        return counts, exact
    if latest_1s:
        endpoint = session.endpoints[:, 0]
        one = session.pools[0]
        latest_price = one["values"][endpoint, 3].astype(np.float64)
        latest_valid = one["valid"][endpoint, 3].astype(bool) & (latest_price > 0)
    slot = 0
    for frame, (pool, targets) in enumerate(zip(session.pools, session.targets)):
        close = pool["values"][:, 3].astype(np.float64)
        valid = pool["valid"][:, 3].astype(bool)
        if latest_1s:
            anchor, available = latest_price, latest_valid
        else:
            ends = session.endpoints[:, frame]
            last = np.maximum.accumulate(np.where(valid, np.arange(len(close)), -1))[ends]
            anchor = close[last.clip(0)]
            available = (last >= ends - 63) & (anchor > 0)
        for indices in targets.T:
            safe = indices.clip(0)
            keep = available & (indices >= 0) & valid[safe]
            base, actual = anchor[keep], close[safe[keep]]
            move = (10000 if version == 2 else 100) * (actual - base) / base.clip(1e-12)
            band = np.searchsorted(price_edges, base, side="right")
            group = center + np.sign(move).astype(np.int64) * (np.searchsorted(edges, abs(move)) + (version == 2))
            counts[slot] = np.bincount(band * moves + group, minlength=prices * moves).reshape(prices, moves)
            exact[slot] = np.bincount(band[actual == base], minlength=prices)
            slot += 1
    return counts, exact


class TrainingCensus:
    """Track only fully committed sessions so a partial-session resume is exact."""

    def __init__(self, output, release_hash, pass_index, saved, cursor, *, version=1, latest_1s=False):
        grouping = GROUPING_V2 if version == 2 else GROUPING
        if latest_1s:
            grouping = dict(grouping, anchor="trade close from the last completed 1s origin bar")
        prices = len(grouping["price_edges"]) + 1
        moves = len(MOVE_LABELS_V2) if version == 2 else MOVES
        self.grouping = grouping
        self.path = output / ("training-target-distribution-v2.json" if version == 2 else
                              "training-target-distribution.json")
        self.identity = dict(release=release_hash, grouping_hash=digest(grouping))
        self.pass_index = pass_index
        if self.path.exists():
            published = json.loads(self.path.read_text())
            if any(published.get(k) != v for k, v in self.identity.items()):
                raise ValueError("Training census identity differs")
            self.active = False
            return
        self.active = saved is not None or cursor == (0, 0)
        if saved is not None:
            if saved["identity"] != self.identity or saved["pass_index"] != pass_index or saved["sessions"] != cursor[0]:
                raise ValueError("Training census checkpoint differs from committed traversal")
            self.sessions, self.origins = saved["sessions"], saved["origins"]
            self.counts = np.asarray(saved["counts"], dtype=np.int64)
            self.exact = np.asarray(saved["exact"], dtype=np.int64)
        else:
            self.sessions = self.origins = 0
            self.counts = np.zeros((SLOTS, prices, moves), dtype=np.int64)
            self.exact = np.zeros((SLOTS, prices), dtype=np.int64)

    def commit(self, index, session):
        if index != self.sessions:
            raise ValueError("Training census received an out-of-order session")
        counts, exact = session.diagnostic_counts
        self.counts += counts
        self.exact += exact
        self.sessions += 1
        self.origins += len(session.origins)

    def state(self):
        return dict(identity=self.identity, pass_index=self.pass_index, sessions=self.sessions,
                    origins=self.origins, counts=self.counts.tolist(), exact=self.exact.tolist())

    def publish(self, sessions, origins):
        if (self.sessions, self.origins) != (sessions, origins):
            raise ValueError("Training census differs from certified split coverage")
        write_json(self.path, dict(**self.identity, data_pass=self.pass_index+1, grouping=self.grouping,
                                   sessions=sessions, origins=origins, counts=self.counts.tolist(),
                                   exact_flat=self.exact.tolist()))


class MoveMetrics:
    """Fixed-size, graph-capture-safe reductions for trade closes."""
    stripes = 32
    error_bins = 97

    def __init__(self, device, *, version=1):
        self.v2 = version == 2
        move_edges = MOVE_EDGES_BPS if self.v2 else MOVE_EDGES
        price_edges = PRICE_EDGES_V2 if self.v2 else PRICE_EDGES
        self.center = len(move_edges) + self.v2
        self.move_count, self.price_count = 2 * self.center + 1, len(price_edges) + 1
        self.field_count = 9 if self.v2 else 7
        self.moves = torch.tensor(move_edges, dtype=torch.float64, device=device)
        self.prices = torch.tensor(price_edges, dtype=torch.float64, device=device)
        cells = self.move_count * self.price_count
        self.totals = torch.zeros((self.field_count, SLOTS, cells * self.stripes),
                                  dtype=torch.float64, device=device)
        self.hist = torch.zeros((SLOTS, cells * self.error_bins * 4),
                                dtype=torch.int64, device=device)
        if self.v2:
            self.dollars = torch.tensor(DOLLAR_EDGES, dtype=torch.float64, device=device)
            self.dollar_totals = torch.zeros((4, SLOTS, len(DOLLAR_LABELS) * self.stripes),
                                             dtype=torch.float64, device=device)
            self.direction = torch.zeros((SLOTS, cells * 3 * self.stripes), dtype=torch.int64, device=device)

    def reset(self):
        self.totals.zero_()
        self.hist.zero_()
        if self.v2:
            self.dollar_totals.zero_()
            self.direction.zero_()

    def add(self, forecast, actual, anchor, keep):
        divisor = torch.where(keep, anchor.clamp_min(1e-12), 1)
        actual_delta = torch.where(keep, actual - anchor, 0)
        forecast_delta = torch.where(keep, forecast - anchor, 0)
        scale = 10000 if self.v2 else 100
        move = scale * actual_delta / divisor
        groups = self.center + move.sign().long() * (torch.bucketize(move.abs().contiguous(), self.moves) + self.v2)
        bands = torch.bucketize(torch.where(keep, anchor, 1).contiguous(), self.prices, right=True)
        group = (bands * self.move_count + groups).T.contiguous()
        forecast_move = scale * forecast_delta / divisor
        predicted_flat = forecast_move.abs() <= (MOVE_EDGES_BPS[0] if self.v2 else MOVE_EDGES[0])
        forecast_sign = forecast_move.sign() if self.v2 else torch.where(predicted_flat, 0, forecast_move.sign())
        actual_sign = (groups - self.center).sign()
        error = torch.where(keep, forecast - actual, 0)
        absolute = error.abs()
        baseline = actual_delta.abs()
        hit = keep & (forecast_sign == actual_sign)
        fields = (keep, hit, absolute, baseline, error, keep & predicted_flat, keep & (actual_delta == 0))
        if self.v2:
            fields += (scale * absolute / divisor, scale * baseline / divisor)
        fields = torch.stack(fields).transpose(1, 2)
        # Stripe hot cells such as near-flat to reduce scatter contention.
        rows = torch.arange(len(forecast), device=forecast.device)
        index = group * self.stripes + rows % self.stripes
        self.totals.scatter_add_(-1, index.expand_as(fields), fields)
        if self.v2:
            predicted = (forecast_move > self.moves[0]).long() - (forecast_move < -self.moves[0]).long() + 1
            direction_index = (group * 3 + predicted.T) * self.stripes + rows % self.stripes
            self.direction.scatter_add_(-1, direction_index, keep.T.long())
            dollar_group = len(DOLLAR_EDGES) + 1 + actual_sign.long() * (
                torch.bucketize(baseline.contiguous(), self.dollars) + 1)
            dollar_index = dollar_group.T.contiguous() * self.stripes + rows % self.stripes
            self.dollar_totals.scatter_add_(-1, dollar_index.expand_as(fields[:4]), fields[:4])
        # Log-spaced dollar bins give bounded-memory P90 brackets. Bin 0
        # covers tiny errors; the last bin covers overflow without clipping MAE.
        error_bin = ((absolute.clamp_min(2.**-16).log2() + 16) * 3).floor().long().clamp(0, self.error_bins-1)
        self.hist.scatter_add_(-1, (group * self.error_bins + error_bin.T) * 4 + rows % 4,
                               keep.T.long())
        return group, fields, actual_delta

    def result(self):
        totals = self.totals.view(self.field_count, SLOTS, self.price_count, self.move_count, self.stripes).sum(-1).cpu().numpy()
        hist = self.hist.view(SLOTS, self.price_count, self.move_count, self.error_bins, 4).sum(-1).cpu().numpy()
        if not np.array_equal(totals[0], hist.sum(-1)):
            raise ValueError("Forecast diagnostic histogram and pair counts differ")
        result = {"move_grouping_version": 2} if self.v2 else {}
        fine = FINE_V2 if self.v2 else "fine_move"
        dollar = (self.dollar_totals.view(4, SLOTS, len(DOLLAR_LABELS), self.stripes).sum(-1).cpu().numpy()
                  if self.v2 else None)
        if self.v2:
            result["direction_deadband_bps"] = float(MOVE_EDGES_BPS[0])
            direction = self.direction.view(SLOTS, self.price_count, self.move_count, 3, self.stripes).sum(-1).cpu().numpy()
            if not np.array_equal(direction.sum(-1), totals[0]):
                raise ValueError("Direction classification and valid pair counts differ")
        for slot, prefix in enumerate(SLOT_NAMES):
            for band in range(-1, self.price_count):
                cells = totals[:, slot].sum(1) if band == -1 else totals[:, slot, band]
                bins = hist[slot].sum(0) if band == -1 else hist[slot, band]
                for group, (n, hits, error, base, bias, flat, exact) in enumerate(cells[:7].T):
                    key = f"{prefix}/trade/{fine}/{band}/{group}"
                    result[f"{key}/count"] = int(n)
                    result[f"{key}/exact_flat_count"] = int(exact)
                    if self.v2 and band >= 0 and n:
                        for label, count in zip(("down", "flat", "up"), direction[slot, band, group]):
                            result[f"{key}/predicted_{label}_1bp_count"] = int(count)
                    if n:
                        selected = int(np.searchsorted(bins[group].cumsum(), math.ceil(.9 * n)))
                        result.update({f"{key}/direction_accuracy_pct": 100 * hits / n,
                                       f"{key}/close_mae": error / n,
                                       f"{key}/persistence_close_mae": base / n,
                                       f"{key}/signed_error": bias / n,
                                       f"{key}/predicted_near_flat_pct": 100 * flat / n,
                                       f"{key}/p90_lower": 0. if selected == 0 else 2.**(selected/3-16)})
                if self.v2 and band >= 0:
                    n, hits, error, base, _, _, _, bps, bps_base = cells.sum(1)
                    key = f"{prefix}/trade/price_summary/{band}"
                    result[f"{key}/count"] = int(n)
                    if n:
                        result.update({f"{key}/close_mae": error / n,
                                       f"{key}/persistence_close_mae": base / n,
                                       f"{key}/mae_bps": bps / n, f"{key}/baseline_bps": bps_base / n,
                                       f"{key}/error_share_pct": 100 * error / totals[2, slot].sum()
                                       if totals[2, slot].sum() else 0.})
            if self.v2:
                if not np.array_equal(dollar[0, slot].sum(), totals[0, slot].sum()):
                    raise ValueError("Dollar and bps pair counts differ")
                for group, (n, hits, error, base) in enumerate(dollar[:, slot].T):
                    key = f"{prefix}/trade/dollar_move/{group}"
                    result[f"{key}/count"] = int(n)
                    if n:
                        result.update({f"{key}/direction_accuracy_pct": 100 * hits / n,
                                       f"{key}/close_mae": error / n, f"{key}/persistence_close_mae": base / n})
        return result
