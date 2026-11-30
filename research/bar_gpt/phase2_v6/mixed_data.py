"""Join already eligible training origins into deterministic mixed-session groups."""
from dataclasses import dataclass

import numpy as np
import polars as pl

from ..phase2_v5.data import Session
from ..phase2_v5.unique_data import UniqueRelease
from .eligible_data import SOURCE_FIELDS


@dataclass
class MixedSession(Session):
    pool_starts: tuple = ()
    update_sizes: tuple = ()


def join_sessions(sessions, batch_size):
    """Keep each 64-bar window and target within its original physical pool."""
    pools, starts, targets = [], [], []
    endpoints = [session.endpoints.copy() for session in sessions]
    for frame in range(endpoints[0].shape[1]):
        parts = [session.pools[frame] for session in sessions]
        offsets = np.r_[0, np.cumsum([len(part) for part in parts[:-1]])]
        pools.append(np.concatenate(parts))
        starts.append(offsets)
        combined = []
        for session, ends, offset in zip(sessions, endpoints, offsets):
            ends[:, frame] += offset
            indices = session.targets[frame]
            combined.append(np.where(indices >= 0, indices+offset, -1).astype(np.int32))
        targets.append(np.concatenate(combined))
    sizes = []
    for session in sessions:
        full, tail = divmod(len(session.origins), batch_size)
        sizes.extend([batch_size]*full)
        if tail:
            sizes.append(tail)
    return MixedSession(pools, np.concatenate(endpoints), targets, np.concatenate([s.origins for s in sessions]),
                        "mixed-eligible", 0, pool_starts=tuple(starts), update_sizes=tuple(sizes))


def mixed_groups(n, width, locality):
    """Draw each group from distinct adjacent locality blocks when possible."""
    block = width*locality
    end = n//block*block
    complete = np.arange(end).reshape(-1, width, locality).transpose(0, 2, 1).reshape(-1,width)
    tail = np.arange(end,n)
    tail = np.concatenate([tail[i::locality] for i in range(locality)])
    return complete, tail


class MixedTraversal(UniqueRelease):
    """A training group is a cursor unit; held-out rows keep their original identities."""
    def __init__(self, ordered, width, batch_size):
        self.ordered, self.width, self.batch_size = ordered, width, batch_size
        self.training = ordered.rows.filter(pl.col("split")==0).select(*SOURCE_FIELDS)
        self.holdout = ordered.rows.filter(pl.col("split")==1)
        self.members, self.tail = mixed_groups(len(self.training), width, max(1,ordered.locality))
        lengths = self.training["eligible"].to_numpy()
        counts = lengths[self.members].sum(1).tolist()
        counts.extend(int(lengths[self.tail[i:i+width]].sum()) for i in range(0,len(self.tail),width))
        self.groups = len(counts)
        # Evaluation still indexes the real path and hash for each held-out session.
        train = pl.DataFrame(dict(path=[""]*len(counts), sha=[""]*len(counts), split=[0]*len(counts),
                                  candidates=counts, eligible=counts))
        valid = self.holdout.select("path","sha","split","candidates","eligible")
        super().__init__(ordered.root, pl.concat([train,valid], how="vertical_relaxed"), ordered.locality)

    def iter_load(self, split, start):
        if split == 1:
            for i, row in enumerate(self.holdout.select(*SOURCE_FIELDS).iter_rows(), self.groups):
                if i >= start:
                    yield i, row
            return
        for i in range(start,self.groups):
            if i < len(self.members):
                yield i, self.members[i]
            else:
                tail = (i-len(self.members))*self.width
                yield i, self.tail[tail:tail+self.width]

    def load(self, index, rows):
        if index >= self.groups:
            return self.ordered.load(index, rows)
        sessions = [self.ordered.load(int(i), self.training.row(int(i)))[1] for i in rows]
        return index, join_sessions(sessions,self.batch_size)


class MixedRelease:
    def __init__(self, base, width, batch_size):
        self.base, self.width, self.batch_size = base, width, batch_size

    def order_for_pass(self, index):
        return MixedTraversal(self.base.order_for_pass(index), self.width, self.batch_size)
