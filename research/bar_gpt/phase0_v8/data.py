"""Build a restartable physical-bar union from the sealed Phase 2 catalog."""
from collections import OrderedDict, defaultdict
import hashlib
import io
import json
from pathlib import Path
from uuid import uuid4

import numpy as np
import polars as pl

from ..phase2_v5.unique_data import POOL_KEYS, load_unique_release
from ..v5.phase2_ar_shards.contract import BAR, CUTOFF, FRAMES
from ..v5.shards.contract import digest, file_hash, publish_file, write_json
from ..v5.shards.sql import clock


BAR_BYTES = np.dtype(f"V{BAR.itemsize}")
ROW = np.dtype(BAR.descr + [("previous_us", "<i8")])
MONTH_BUCKET_US = 28 * 86_400_000_000
VALIDATION_END = clock("2027-01-01", 4)
BUFFER_BYTES = 64 * 2**20  # Per worker. The complete group spills if it exceeds this.


def source_groups(certificate):
    release, receipt = load_unique_release(certificate)
    rows = release.rows.select("path", "sha", "split").with_columns(
        pl.col("path").str.split("/").list.get(2).alias("instrument"))
    groups = [(int(split), key, list(part.select("path","sha").iter_rows()))
              for (split,key), part in rows.sort(["split","path"]).group_by(
                  "split","instrument", maintain_order=True)]
    return release.root, receipt, groups


def unique_bars(records):
    """Deduplicate identical rows and retain every distinct adjustment basis."""
    if len(records) < 2:
        return records
    times = records["end_us"]
    if (times[1:] < times[:-1]).any():
        records = records[np.argsort(times, kind="stable")]
        times = records["end_us"]
    repeated = times[1:] == times[:-1]
    if not repeated.any():
        return records
    raw = records.view(BAR_BYTES)
    equal = raw[1:] == raw[:-1]
    if (repeated & ~equal).any():
        affected = np.unique(times[1:][repeated & ~equal])
        touched = np.isin(times, affected)
        variants = np.unique(raw[touched]).view(BAR)
        unique = np.concatenate((records[~touched & np.r_[True, ~repeated]],variants))
        return unique[np.argsort(unique["end_us"],kind="stable")]
    return records[np.r_[True, ~repeated]]


def bar_group(source, runtime, split, instrument, files, *, authority, stopped=lambda: False,
              buffer_bytes=BUFFER_BYTES):
    """Keep small instruments in memory and preserve the existing disk path for larger ones."""
    root = runtime / ("train" if split == 0 else "validation") / instrument
    root.mkdir(parents=True, exist_ok=True)
    proof = root/"complete.json"
    binding = digest(dict(authority=authority, split=split, instrument=instrument, files=files))
    if proof.exists():
        value = json.loads(proof.read_text())
        if value["binding"] != binding:
            raise ValueError("Bar-group identity changed on resume")
        for part in value["parts"]:
            if not (runtime/part["path"]).is_file():
                raise FileNotFoundError(runtime/part["path"])
        return value
    scratch = root/f"scratch-{uuid4().hex}"
    scratch.mkdir()
    counts = {"read":0,"other_year":0,"accepted_exposures":0,"unique":0}
    handles = OrderedDict()
    buffered = defaultdict(list)
    buffered_bytes = 0
    spilling = buffer_bytes == 0

    def spill(path, rows):
        stream = handles.pop(path,None)
        if stream is None:
            if len(handles) >= 40:
                handles.popitem(last=False)[1].close()
            stream = path.open("ab")
        handles[path] = stream
        rows.tofile(stream)

    try:
        for rel, sha in files:
            if stopped():
                raise InterruptedError("Physical-bar preparation paused")
            content = (source/rel).read_bytes()
            if hashlib.sha256(content).hexdigest() != sha:
                raise ValueError(f"Phase 2 session hash differs: {rel}")
            with np.load(io.BytesIO(content), allow_pickle=False) as archive:
                for frame, key in zip(FRAMES,POOL_KEYS):
                    raw = archive[key]
                    counts["read"] += len(raw)
                    times = raw["end_us"]
                    allowed = (times < CUTOFF if split == 0 else
                               (times >= CUTOFF) & (times < VALIDATION_END))
                    counts["other_year"] += int((~allowed).sum())
                    rows = raw[allowed]
                    counts["accepted_exposures"] += len(rows)
                    if not len(rows):
                        continue
                    # Slices below share this entire allocation. Count it once,
                    # before taking any slices, to keep the per-worker bound.
                    if not spilling:
                        buffered_bytes += rows.nbytes
                        if buffered_bytes > buffer_bytes:
                            for path, chunks in buffered.items():
                                for chunk in chunks:
                                    spill(path,chunk)
                            buffered.clear()
                            spilling = True
                    buckets = rows["end_us"] // MONTH_BUCKET_US
                    boundaries = np.r_[0, np.flatnonzero(np.diff(buckets)) + 1, len(rows)]
                    for left,right in zip(boundaries[:-1],boundaries[1:]):
                        path = scratch/f"{frame:011d}-{buckets[left]:06d}.raw"
                        if spilling:
                            spill(path,rows[left:right])
                        else:
                            buffered[path].append(rows[left:right])
    finally:
        for stream in handles.values():
            stream.close()
    records = []
    previous = {}
    for shard in sorted(scratch.glob("*.raw") if spilling else buffered):
        frame = int(shard.stem.split("-")[0])
        if spilling:
            raw_rows = np.fromfile(shard, dtype=BAR)
        else:
            chunks = buffered.pop(shard)
            raw_rows = chunks[0] if len(chunks) == 1 else np.concatenate(chunks)
            del chunks
        source_rows = unique_bars(raw_rows)
        times = source_rows["end_us"]
        distinct, inverse = np.unique(times, return_inverse=True)
        before = np.r_[previous.get(frame, distinct[0]), distinct[:-1]]
        previous[frame] = distinct[-1]
        result = np.empty(len(times), dtype=ROW)
        for field in BAR.names:
            result[field] = source_rows[field]
        result["previous_us"] = before[inverse]
        final = root/f"{shard.stem}.npy"
        temp = scratch/f"{shard.stem}.npy"
        np.save(temp, result, allow_pickle=False)
        sha = file_hash(temp)
        publish_file(temp,final)
        if file_hash(final) != sha:
            raise ValueError(f"Physical bar part readback differs: {final}")
        counts["unique"] += len(result)
        records.append(dict(path=final.relative_to(runtime).as_posix(),frame=frame,bars=len(result),sha256=sha))
        if spilling:
            shard.unlink()
    scratch.rmdir()
    value = dict(binding=binding, split=split, instrument=instrument, sessions=len(files), counts=counts,
                 parts=records)
    write_json(proof,value)
    return value


def prepared_blocks(parts, *, seed, max_bars=262144):
    """Shuffle disk parts while keeping each read sequential and bounded."""
    rng = np.random.default_rng(seed)
    block, size = [], 0
    for part in rng.permutation(len(parts)):
        row = parts[part]
        for offset in range(0, row["bars"], max_bars):
            stop = min(row["bars"],offset+max_bars)
            if block and size + stop - offset > max_bars:
                yield tuple(block)
                block, size = [], 0
            block.append((row, offset, stop))
            size += stop-offset
    if block:
        yield tuple(block)


def read_block(root: Path, block):
    result = []
    for part, start, stop in block:
        path = root/part["path"]
        with path.open("rb") as stream:
            rows = np.load(stream, allow_pickle=False, mmap_mode=None) if start == 0 and stop == part["bars"] else None
        if rows is None:
            rows = np.load(path, mmap_mode="r", allow_pickle=False)[start:stop].copy()
        if rows.dtype != ROW or len(rows) != stop-start:
            raise ValueError(f"Invalid physical-bar batch part: {path}")
        result.append((part["frame"],rows))
    return result
