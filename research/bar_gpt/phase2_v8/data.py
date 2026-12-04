"""Forming labels, observable prefixes and exact interval matching from sealed bars."""
from datetime import datetime, timezone

import numpy as np
import torch
from numba import njit

from ..phase2_v5.data import log_grid
from ..phase2_v5.model import HORIZONS, SLOTS
from ..phase2_v6.close_trials import quote_context
from ..phase2_v6.data import BarSession
from ..v5.phase2_ar_shards.contract import FRAMES
from ..v5.shards.sql import clock
from zoneinfo import ZoneInfo


SECOND = 1_000_000
DURATIONS = (*FRAMES[:-1], 23400 * SECOND)
STARTS = tuple(np.cumsum((0, *HORIZONS[:-1])).tolist())
NY = ZoneInfo("America/New_York")
# The extra column is the child's forming prediction, when such a head exists.
CHILD_SLOTS = tuple(((SLOTS + f - 1,) if f else ()) +
                    tuple(range(STARTS[f], STARTS[f] + HORIZONS[f])) for f in range(4))
FIELDS = (0, 1, 2, 3, 4, 5, 9, 10, 15, 16)
PRICE_FIELDS = (0, 1, 2, 3, 6, 7, 8, 9, 12, 13, 14, 15)


def forming_clocks(origins, day):
    """This clock-only path is deliberately independent of label availability."""
    ends = [(origins // width + 1) * width for width in DURATIONS[1:4]]
    ends.append(np.full_like(origins, clock(day, 16)))
    ends = np.stack(ends, axis=1)
    starts = ends - np.asarray(DURATIONS[1:])
    return starts, ends, (starts < origins[:, None]) & (origins[:, None] < ends)


@njit(nogil=True)
def prefixes(closes, values, valid, starts, cuts):
    """Scan each 1s pool once per frame, using only bars completed by each cutoff.

    Dense coverage is tracked independently from source-valid fields. Sparse
    history is still a useful input, but cannot prove an exact rollup.
    """
    output = np.zeros((len(starts), 4, 18), np.float32)
    observed = np.zeros(output.shape, np.bool_)
    dense = np.zeros((len(starts), 4), np.bool_)
    for f in range(4):
        last_start = -1
        position = 0
        state = np.zeros(18, np.float64)
        keep = np.zeros(18, np.bool_)
        count = 0
        complete_trade = True
        for i in range(len(starts)):
            start, cut = starts[i, f], cuts[i, f]
            if start != last_start:
                position = np.searchsorted(closes, start, "right")
                state[:] = 0
                keep[:] = False
                count = 0
                complete_trade = True
                last_start = start
            while position < len(closes) and closes[position] <= cut:
                for j in range(18):
                    # Close and quote size represent the terminal snapshot:
                    # an invalidation must not be replaced with an older quote.
                    terminal = j == 9 or j == 10 or j == 15 or j == 16
                    if not valid[position, j]:
                        if j < 6:
                            complete_trade = False
                        if terminal:
                            keep[j] = False
                        continue
                    value = values[position, j]
                    if j == 4 or j == 5 or j == 11 or j == 17:
                        state[j] += value
                    elif not keep[j] or j % 6 >= 3:
                        state[j] = value
                    elif j % 6 == 1:
                        state[j] = max(state[j], value)
                    elif j % 6 == 2:
                        state[j] = min(state[j], value)
                    keep[j] = True
                position += 1
                count += 1
            output[i, f] = state
            observed[i, f] = keep
            dense[i, f] = complete_trade and (cut - start) >= 0 and (cut - start) == count * SECOND
    return output, observed, dense


def align_children(child_starts, child_ends, start, end, cut, prefix_ok):
    """Exact tiling: match the two edges and rule out missing or overlapping slots."""
    selected = ((child_starts >= cut[:, None]) & (child_ends <= end[:, None])
                & (child_ends > child_starts) & (child_starts >= start[:, None]))
    available = np.where(selected, child_ends - child_starts, 0).sum(1)
    first = np.where(selected, child_starts, np.iinfo(np.int64).max).min(1)
    last = np.where(selected, child_ends, 0).max(1)
    previous_ends = np.maximum.accumulate(np.where(selected, child_ends, 0), axis=1)[:, :-1]
    overlap = (selected[:, 1:] & (child_starts[:, 1:] < previous_ends)).any(1)
    exact = prefix_ok & ~overlap & (cut < end) & (available == end - cut) & (first == cut) & (last == end)
    return selected & exact[:, None]


def contained_children(child_starts, child_ends, start, end):
    """Find complete lower candles inside the larger interval."""
    return ((child_starts >= start[:, None]) & (child_ends <= end[:, None])
            & (child_ends > child_starts))


def physical_plan(pools, targets, origins):
    day = datetime.fromtimestamp(int(origins[0]) / SECOND, timezone.utc).astimezone(NY).date().isoformat()
    start, end, active = forming_clocks(origins, day)
    labels, next_end = [], []
    for f, pool in enumerate(pools):
        closes = pool["end_us"]
        table = targets[f]
        next_end.append(np.where(table >= 0, closes[table.clip(min=0)], 0))
        if not f:
            continue
        idx = closes.searchsorted(end[:, f-1]).clip(max=len(closes)-1)
        labels.append(np.where(active[:, f-1] & (closes[idx] == end[:, f-1]), idx, -1))
    one = pools[0]
    observed = np.broadcast_to(origins[:, None], start.shape)
    partial, partial_valid, _ = prefixes(one["end_us"], one["values"], one["valid"], start, observed)
    elapsed = np.where(active, (observed - start) / np.asarray(DURATIONS[1:]), 0).astype(np.float32)
    partial_valid &= active[..., None]

    cut = np.stack([origins // width * width for width in DURATIONS[:-1]], axis=1)
    cut = np.maximum(cut, start)
    before, before_valid, prefix_ok = prefixes(one["end_us"], one["values"], one["valid"], start, cut)
    layouts = np.zeros((len(origins), 4, 2, 2, max(map(len, CHILD_SLOTS))), np.bool_)
    for f in range(4):
        e = next_end[f]
        s = np.where(e > 0, e - DURATIONS[f], 0)
        if f:
            s = np.column_stack((np.where(active[:, f-1], start[:, f-1], 0), s))
            e = np.column_stack((np.where(active[:, f-1], end[:, f-1], 0), e))
        width = len(CHILD_SLOTS[f])
        next_close = next_end[f+1][:, 0]
        next_start = np.where(next_close > 0, next_close - DURATIONS[f+1], 0)
        layouts[:, f, 0, 0, :width] = align_children(
            s, e, next_start, next_close, next_start, next_close > 0)
        layouts[:, f, 1, 0, :width] = align_children(
            s, e, start[:, f], end[:, f], cut[:, f], active[:, f] & prefix_ok[:, f])
        layouts[:, f, 0, 1, :width] = contained_children(s, e, next_start, next_close)
        layouts[:, f, 1, 1, :width] = contained_children(s, e, start[:, f], end[:, f]) & active[:, f, None]
    return np.stack(labels, axis=1), elapsed, partial, partial_valid, before[..., FIELDS], before_valid[..., FIELDS], layouts


def session_plan(session):
    """Compute plans per physical pool, even inside a mixed optimizer group."""
    starts = getattr(session, "pool_starts", ())
    if not starts:
        return physical_plan(session.pools, session.targets, session.origins)
    spans = [np.r_[frame, len(pool)] for frame, pool in zip(starts, session.pools)]
    rows = np.r_[0, session.endpoints[:, 0].searchsorted(spans[0][1:-1]), len(session.origins)]
    plans = []
    for group, (begin, stop) in enumerate(zip(rows[:-1], rows[1:])):
        offsets = [span[group] for span in spans]
        pools = [pool[span[group]:span[group+1]] for pool, span in zip(session.pools, spans)]
        targets = [np.where(x >= 0, x-offset, -1) for table, offset in zip(session.targets, offsets)
                   for x in (table[begin:stop],)]
        plan = list(physical_plan(pools, targets, session.origins[begin:stop]))
        plan[0] = np.where(plan[0] >= 0, plan[0]+np.asarray(offsets[1:]), -1)
        plans.append(plan)
    return tuple(np.concatenate(parts) for parts in zip(*plans))


class FormingSession(BarSession):
    """Reuse the physical-bar cache, uploading only small per-origin side arrays."""

    def __init__(self, session, teacher, token_batch, device, *, metrics=True, **kwargs):
        super().__init__(session, teacher, token_batch, device, metrics=False, **kwargs)
        labels, elapsed, partial, observed, prefix, prefix_valid, matches = session_plan(session)
        transferred = [torch.from_numpy(np.ascontiguousarray(x)).to(device, non_blocking=True)
                       for x in (labels, elapsed, partial, observed, prefix, prefix_valid, matches)]
        self.labels, elapsed, partial, observed, self.prefix, self.prefix_valid, self.matches = transferred
        raw, _, valid, _ = self.targets[0]
        required = self.rows[:, 0]
        latest_bar, latest_valid = raw[required], valid[required]
        self.latest = latest_bar[:, [3, 9, 15]]
        self.latest_ok = latest_valid[:, [3, 9, 15]]
        _, _, self.quote = quote_context(latest_bar, latest_valid)
        base = torch.where(self.latest_ok, self.latest, 1).clamp_min(1e-12).log()
        self.observed_extrema = partial[..., 1:3].contiguous()
        self.observed_extrema_valid = observed[..., 1:3].contiguous()
        price = log_grid(partial, observed).reshape(-1, 4, 3, 6)
        safe = observed.reshape_as(price)
        price_fields = (100 * (price[..., :4] - base[:, None, :, None])).asinh()
        fields = torch.cat((torch.where(safe[..., :4] & self.latest_ok[:, None, :, None], price_fields, 0),
                            torch.where(safe[..., 4:], .1 * price[..., 4:], 0)), dim=-1)
        self.partial_features = torch.cat((fields.flatten(2), observed.float(), elapsed[..., None]), dim=-1)
        self.extra_stream_tensors = (self.labels, self.prefix, self.prefix_valid, self.matches, self.quote,
                                     self.latest, self.latest_ok, self.partial_features,
                                     self.observed_extrema, self.observed_extrema_valid)

    def batch(self, indices, *, metrics=False, window_buffer=None):
        bank, logs, valid, _ = super().batch(indices, metrics=False, window_buffer=window_buffer)
        evidence = None
        if metrics:
            raw = torch.cat([pool[table[indices].clamp_min(0)] for pool, _, _, table in self.targets], 1)
            evidence = (raw, self.latest[indices, None].expand(-1, SLOTS, -1),
                        self.latest_ok[indices, None].expand(-1, SLOTS, -1))
        return (*bank, self.quote[indices], self.partial_features[indices]), logs, valid, evidence

    def forecast_anchors(self, indices):
        anchors, anchor_valid = super().forecast_anchors(indices)
        # Broadcast the price reference across timeframes while preserving each
        # timeframe's existing activity units and coordinates.
        latest = anchors[:, :1].expand_as(anchors)
        latest_ok = anchor_valid[:, :1].expand_as(anchor_valid)
        for start in (0, 6, 12):
            anchors[..., start:start+4] = latest[..., start:start+4].clone()
            anchor_valid[..., start:start+4] = latest_ok[..., start:start+4].clone()
        forming_logs, forming_valid = [], []
        labels = self.labels[indices]
        for f, (_, pool, ok, _) in enumerate(self.targets[1:]):
            rows = labels[:, f].clamp_min(0)
            forming_logs.append(pool[rows])
            forming_valid.append(ok[rows] & (labels[:, f:f+1] >= 0))
        # Causal features above have no dependency on this supervision bundle.
        return (anchors, anchor_valid, torch.stack(forming_logs, 1), torch.stack(forming_valid, 1),
                self.prefix[indices], self.prefix_valid[indices], self.matches[indices],
                self.observed_extrema[indices], self.observed_extrema_valid[indices],
                self.partial_features[indices, :, -1])

    def consistency_mask(self, indices):
        # Existing trainer calls this hook when it appends loss-only extras.
        return self.latest_ok[indices]
