"""Prepare immutable physical bars once and select causal anchors per origin."""
import numpy as np
import torch

from ..phase2_v5.data import DeviceSession, packed_pools
from ..phase2_v6.close_trials import quote_context
from ..phase2_v6.consistency import interval_matches
from ..phase2_v6.eligible_data import EligibleRelease
from .model import anchor_logs


class SampleRelease(EligibleRelease):
    def __init__(self, root, rows, index, locality, full_counts):
        super().__init__(root, rows, index, locality)
        self.full_counts = full_counts

    def with_rows(self, rows):
        return SampleRelease(self.root, rows, self.index, self.locality, self.full_counts)

    def load(self, index, row):
        count = row[-1]
        _, session = super().load(index, (*row[:-1], self.full_counts[row[4]]))
        ids = np.linspace(0, len(session.origins) - 1, count, dtype=np.int64)
        session.origins = session.origins[ids]
        session.endpoints = session.endpoints[ids]
        session.targets = [target[ids] for target in session.targets]
        return index, session


def latest_references(logs, valid, endpoints):
    values, last = anchor_logs(logs, valid)
    selected = last[endpoints]
    known = selected >= endpoints[:, None] - 63
    channels = torch.arange(values.shape[-1], device=logs.device)
    resolved = torch.where(known, values[selected.clamp_min(0), channels], 0.)
    # The certified gate guarantees that this exact completed trade close is valid.
    resolved[:, 0] = logs[endpoints, 3]
    known[:, 0] = valid[endpoints, 3]
    return resolved, known


def select_policy(refs, price, activity):
    prices = refs[..., :1] if price == "local" else refs[:, :1, :1].expand(-1, 5, -1)
    quantities = refs[..., 1:] if activity == "local" else refs[:, :1, 1:].expand(-1, 5, -1)
    return torch.cat((prices, quantities), -1)


class JointSession(DeviceSession):
    def __init__(self, session, teacher, token_batch, device, *, price, activity,
                 reuse=True, metrics=True, **options):
        self.targets, self.anchors, self.loss_anchors, self.missing = [], [], [], []
        packed = packed_pools(teacher, session.pools, device, True, coordinate_bank=True)
        refs, ends_by_frame, physical = [], [], []
        offset = 0
        for frame, (raw, valid, _, logs, prepared) in enumerate(packed):
            code, observed, filtered = prepared
            # The count remains recoverable from the completed volume
            # coordinate even when the original volume field is missing.
            observed[:, 5] = filtered[:, 5]
            starts = getattr(session, "pool_starts", ())
            starts = torch.as_tensor(starts[frame], device=device) if starts else [0]
            observed[starts, 22] = filtered[starts, 22] = False
            physical.append((code, observed, filtered))
            ends = torch.as_tensor(session.endpoints[:, frame], device=device, dtype=torch.int64)
            ends_by_frame.append(ends + offset)
            endpoints, inverse = ends.unique(return_inverse=True)
            resolved, _ = latest_references(logs, valid, endpoints)
            refs.append(resolved[inverse])
            self.loss_anchors.append((logs[endpoints], valid[endpoints], inverse))
            if metrics:
                ix = (3, 9, 15)
                positions = torch.arange(len(logs), device=device)[:, None]
                last_close = torch.where(valid[:, ix], positions, -1).cummax(0).values[endpoints]
                self.anchors.append((raw[last_close.clamp_min(0), ix], last_close >= endpoints[:, None]-63, inverse))
            targets = torch.as_tensor(session.targets[frame], device=device)
            self.targets.append((raw, logs, valid, targets))
            self.missing.append(int((session.targets[frame] < 0).sum()))
            offset += len(raw)
        self.rows = torch.stack(ends_by_frame, -1)
        self.bank, observed, filtered = (torch.cat(fields) for fields in zip(*physical))
        self.features = (self.bank, observed, filtered)
        self.references = select_policy(torch.stack(refs, 1), price, activity)
        self.reuse = reuse and price == activity == "local"
        raw, _, valid, _ = self.targets[0]
        mid, valid_quote, self.quote = quote_context(raw[self.rows[:, 0]], valid[self.rows[:, 0]])
        target = session.targets[0][:, 0]
        exact = (target >= 0) & (session.pools[0]["end_us"][target.clip(min=0)] - session.origins == 1_000_000)
        self.quote_meta = torch.stack((mid.log(), mid, valid_quote, torch.as_tensor(exact, device=device)), -1)
        self.matched = torch.as_tensor(interval_matches(session.pools, session.targets), device=device)
        self.extra_stream_tensors = (observed, filtered, self.references, self.quote, self.quote_meta, self.matched)
        self.cache_hits = self.num_windows = 0

    def batch(self, indices, *, metrics=False, window_buffer=None):
        inputs = (self.features, self.rows[indices], self.references[indices], self.quote[indices], self.reuse)
        return self.targets_for(indices, inputs, metrics)

    def forecast_anchors(self, indices):
        return (*super().forecast_anchors(indices), self.quote_meta[indices])

    def consistency_mask(self, indices):
        return self.matched[indices]
