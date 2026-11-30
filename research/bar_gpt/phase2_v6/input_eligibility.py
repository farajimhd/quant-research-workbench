"""Build one offline, causal eligibility bit per original Phase 2 origin."""
import os

os.environ["PYTHONDONTWRITEBYTECODE"] = "1"

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from functools import partial
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import time

import numpy as np

from ..phase0_v7.eligibility import MIN_PRICE, MAX_PRICE
from ..phase2_v2.train import lease
from ..phase2_v5.model import NAMES
from ..phase2_v5.unique_data import POOL_KEYS, load_unique_release
from ..v5.shards.contract import digest, file_hash, write_json

VERSION = "phase2-input-eligibility-v1"
WIDTH = 64
MINIMUM = (64, 64, 56, 48, 32)
PRICE_FIELDS = (0, 1, 2, 3, 6, 7, 8, 9, 12, 13, 14, 15)
POLICY = dict(version=VERSION, width=WIDTH, minimum=dict(zip(NAMES, MINIMUM)),
              price_range=[MIN_PRICE, MAX_PRICE], trade_close_required=True,
              latest_bar_required=True, target_policy="source-valid-only", bit_order="little")


def usable_bars(pool):
    """Use the certified float32 prices and the original per-feature masks."""
    prices = pool["values"][:, PRICE_FIELDS]
    observed = pool["valid"][:, PRICE_FIELDS].astype(bool)
    in_range = np.isfinite(prices) & (prices >= MIN_PRICE) & (prices <= MAX_PRICE)
    # A missing quote is allowed. An observed out-of-range quote masks the bar
    # in the frozen encoder, so the same bar cannot count toward this gate.
    return observed[:, 3] & np.all(~observed | in_range, axis=1)


def check_frame(pool, endpoints, clocks, minimum):
    """Count usable bars in each exact stored window in O(bars + origins)."""
    if not len(endpoints):
        return np.zeros(0, dtype=bool), np.zeros(0, dtype=bool)
    first, last = endpoints.min(), endpoints.max()
    if first < -1 or last >= len(pool):
        raise ValueError("Invalid stored context endpoint")
    if first >= WIDTH - 1:
        if np.any(pool["end_us"][endpoints] > clocks):
            raise ValueError("Context includes a future candle")
        eligible = usable_bars(pool)
        if eligible.all():
            keep = np.ones(len(clocks), dtype=bool)
            return keep, keep
        sums = np.r_[0, np.cumsum(eligible, dtype=np.int32)]
        return eligible[endpoints], sums[endpoints + 1] - sums[endpoints + 1 - WIDTH] >= minimum
    has_bar = endpoints >= 0
    if np.any(pool["end_us"][endpoints[has_bar]] > clocks[has_bar]):
        raise ValueError("Context includes a future candle")
    complete = endpoints >= WIDTH - 1
    latest = np.zeros(len(clocks), dtype=bool)
    enough = np.zeros_like(latest)
    if not complete.any():
        return latest, enough
    eligible = usable_bars(pool)
    ends = endpoints[complete]
    sums = np.r_[0, np.cumsum(eligible, dtype=np.int32)]
    latest[complete] = eligible[ends]
    enough[complete] = sums[ends + 1] - sums[ends + 1 - WIDTH] >= minimum
    return latest, enough


def scan_session(root, item):
    ordinal, name, sha, split, count = item
    content = (root / name).read_bytes()
    if hashlib.sha256(content).hexdigest() != sha:
        raise ValueError(f"Session payload hash differs: {name}")
    with np.load(io.BytesIO(content), allow_pickle=False) as source:
        clocks = source["clocks"]
        endpoints = source["endpoints"]
        if clocks.shape != (count,) or endpoints.shape != (count, len(MINIMUM)) or np.any(np.diff(clocks) <= 0):
            raise ValueError(f"Unexpected origin grid: {name}")
        accepted = np.ones(count, dtype=bool)
        reasons = []
        for frame, (key, minimum) in enumerate(zip(POOL_KEYS, MINIMUM)):
            latest, enough = check_frame(source[key], endpoints[:, frame], clocks, minimum)
            reasons.extend((count - int(latest.sum()), int((latest & ~enough).sum())))
            accepted &= latest & enough
    return (ordinal, name, split, count, int(accepted.sum()), len(content),
            np.packbits(accepted, bitorder="little").tobytes(), *reasons)


def connect(path):
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    reasons = ",".join(f"{column} INTEGER NOT NULL" for column in reason_columns())
    db.execute("CREATE TABLE IF NOT EXISTS binding (json TEXT NOT NULL)")
    db.execute(f"""CREATE TABLE IF NOT EXISTS masks (
        ordinal INTEGER PRIMARY KEY, path TEXT NOT NULL, split INTEGER NOT NULL,
        candidates INTEGER NOT NULL, accepted INTEGER NOT NULL, bytes INTEGER NOT NULL,
        mask BLOB NOT NULL, {reasons})""")
    return db


def reason_columns():
    for index in range(len(MINIMUM)):
        yield f"latest_{index}"
        yield f"history_{index}"


def summarize(db):
    fields = ("candidates", "accepted", "bytes", *reason_columns())
    sums = ",".join(f"sum({field})" for field in fields)
    rows = db.execute(f"SELECT split,count(*),{sums} FROM masks GROUP BY split ORDER BY split")
    return [dict(zip(("split", "sessions", *fields), row)) for row in rows]


def build(output, certificate, revision, workers, chunk, pilot, processes=False):
    units, parent = load_unique_release(certificate)
    rows = units.rows.with_row_index("ordinal").select("ordinal", "path", "sha", "split", "candidates")
    if pilot:
        rows = rows.sample(n=min(pilot, len(rows)), seed=20261129).sort("ordinal")
    binding = dict(policy=POLICY, parent_hash=parent["hash"], source_revision=revision,
                   parent_catalog_sha256=parent["catalog_sha256"], sessions=len(rows), pilot=pilot)
    output.mkdir(parents=True, exist_ok=True)
    database = output / "masks.sqlite"
    seal = output / "certificate.json"
    with lease(output):
        if seal.exists():
            raise FileExistsError("Eligibility index already sealed")
        with closing(connect(database)) as db:
            pinned = db.execute("SELECT json FROM binding").fetchone()
            if pinned and json.loads(pinned[0]) != binding:
                raise ValueError("Resume source or eligibility policy differs")
            if not pinned:
                db.execute("INSERT INTO binding VALUES (?)", (json.dumps(binding, sort_keys=True),))
                db.commit()
            position = db.execute("SELECT count(*) FROM masks").fetchone()[0]
            origins, accepted, byte_count = db.execute(
                "SELECT coalesce(sum(candidates),0),coalesce(sum(accepted),0),coalesce(sum(bytes),0) FROM masks"
            ).fetchone()
            initial = position
            total = len(rows)
            started = time.perf_counter()
            last_update = float("-inf")
            placeholders = ",".join("?" for _ in range(7 + 2 * len(MINIMUM)))
            statement = f"INSERT INTO masks VALUES ({placeholders})"
            scan = partial(scan_session, units.root)

            def publish(state):
                elapsed = time.perf_counter() - started
                rate = (position - initial) / elapsed if elapsed else 0
                receipt = dict(state=state, sessions_done=position, sessions_total=total,
                               seconds=elapsed, sessions_per_second=rate,
                               eta_seconds=(total - position) / rate if rate else None,
                               origins_done=origins, accepted=accepted, bytes_scanned=byte_count,
                               workers=workers, executor="process" if processes else "thread")
                write_json(output / "progress.json", receipt)
                print(json.dumps(receipt), flush=True)

            executor = ProcessPoolExecutor if processes else ThreadPoolExecutor
            with executor(max_workers=workers) as pool:
                while position < total:
                    if (output / "STOP").exists():
                        publish("stopped")
                        return
                    # Commit an ordered, bounded packet. A failed packet leaves
                    # the last complete checkpoint available for an exact retry.
                    work = rows.slice(position, chunk).iter_rows()
                    results = list(pool.map(scan, work, chunksize=4))
                    with db:
                        db.executemany(statement, results)
                    position += len(results)
                    origins += sum(result[3] for result in results)
                    accepted += sum(result[4] for result in results)
                    byte_count += sum(result[5] for result in results)
                    if time.perf_counter() - last_update >= 5:
                        publish("running")
                        last_update = time.perf_counter()
            counters = summarize(db)
            if sum(item["candidates"] for item in counters) != int(rows["candidates"].sum()):
                raise ValueError("Eligibility masks do not cover the selected origins")
            if db.execute("SELECT count(*) FROM masks WHERE length(mask) != (candidates+7)/8").fetchone()[0]:
                raise ValueError("Invalid packed mask length")
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            publish("pilot-complete" if pilot else "sealing")
        if not pilot:
            manifest = dict(**binding, counts=counters, database_sha256=file_hash(database))
            write_json(seal, dict(**manifest, hash=digest(manifest)))
            write_json(output / "progress.json",
                       dict(json.loads((output / "progress.json").read_text()), state="complete"))


class EligibilityIndex:
    """Read a sealed mask by original catalog ordinal and source path."""

    def __init__(self, root, parent_hash):
        root = Path(root).resolve()
        seal = json.loads((root / "certificate.json").read_text())
        database = root / "masks.sqlite"
        identity = seal.pop("hash")
        if (identity != digest(seal) or seal["parent_hash"] != parent_hash
                or seal["policy"] != POLICY or seal["database_sha256"] != file_hash(database)):
            raise ValueError("Phase 2 eligibility index identity differs")
        self.seal = dict(seal, hash=identity)
        self.db = sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True, check_same_thread=False)
        from threading import Lock
        self.lock = Lock()

    def read(self, ordinal, path, candidates):
        with self.lock:
            row = self.db.execute("SELECT path,candidates,mask FROM masks WHERE ordinal=?", (ordinal,)).fetchone()
        if row is None or row[:2] != (path, candidates):
            raise ValueError("Eligibility mask does not match the original session")
        return np.unpackbits(np.frombuffer(row[2], dtype=np.uint8), count=candidates,
                             bitorder="little").astype(bool)

    def close(self):
        self.db.close()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--release", type=Path, required=True, help="Original certified certificate.json")
    cli.add_argument("--output", type=Path, required=True, help="Dedicated runtime directory for the sidecar")
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--workers", type=int, default=16)
    cli.add_argument("--processes", action="store_true", help="Parallelize parsing across Python processes")
    cli.add_argument("--chunk", type=int, default=256)
    cli.add_argument("--pilot", type=int, default=0, help="Random session sample, with no production certificate")
    args = cli.parse_args()
    if not 1 <= args.workers <= 64 or not args.workers <= args.chunk <= 2048 or args.pilot < 0:
        cli.error("Invalid workers, packet size or pilot count")
    if not args.release.is_file() or not args.output.parent.is_dir() or args.output.resolve() == args.release.parent.resolve():
        cli.error("Supply the certified release and an existing runtime parent for a dedicated sidecar")
    build(args.output, args.release, args.source_revision, args.workers, args.chunk, args.pilot, args.processes)


if __name__ == "__main__":
    main()
