"""Read-only experiment adapters and a restart-safe scalar journal index."""
from __future__ import annotations

import hashlib
from functools import lru_cache
import json
import math
from pathlib import Path
import re
import sqlite3
from statistics import median
from threading import Lock
import time

REPORT_NAME = re.compile(r"^(development-latest|training-sample-latest|validation-(?:final|pass-[0-9]+|[0-9]+)|evaluation-[a-zA-Z0-9_-]+)\.json$")
DETAIL_NAMES = {"tickers": "ticker-metrics.json", "forecasts": "forecast-examples.json"}
DETAIL_SCOPES = ("training", "development", "validation")
TICKER_COLUMNS = ("ticker", "horizon", "count", "mae", "baseline_mae", "direction_pct", "signed_bias", "error_sum")
IDENTITY_FILES = ("experiment.json", "manifest.json", "progress.json")
READ_LIMIT = 32 * 1024 * 1024
TAIL_CHUNK = 24 * 1024 * 1024


def get_json(path, limit=READ_LIMIT):
    try:
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
        if len(data) > limit:
            return {}
        obj = json.loads(data.decode("utf-8-sig"))
        return obj if isinstance(obj, dict) else {}
    except (OSError, UnicodeError, ValueError):
        return {}


@lru_cache(maxsize=64)
def report_status(path, stamp):
    report = get_json(path)
    return {key: report.get(key) for key in
            ("scope", "step", "data_pass", "origins", "sessions", "loss", "origins_per_second", "seconds")} if report else {}


@lru_cache(maxsize=6)
def detail_document(path, stamp, size):
    return get_json(path)


@lru_cache(maxsize=16)
def training_distribution_document(path, stamp, release):
    census = get_json(path)
    grouping = census.get("grouping")
    origins = census.get("origins")
    if not release or census.get("release") != release or not isinstance(grouping, dict):
        raise ValueError("Training census does not match the run's data release.")
    slots = grouping.get("slots")
    prices = grouping.get("price_edges")
    moves = grouping.get("move_edges_bps")
    counts = census.get("counts")
    edges_valid = all(isinstance(edges, list) and 0 < len(edges) <= 64
                      and all(finite(edge) and edge > 0 for edge in edges)
                      and edges == sorted(set(edges)) for edges in (prices, moves))
    if (grouping.get("version") != 2 or not edges_valid or type(origins) is not int or origins <= 0
            or not isinstance(slots, list) or not 0 < len(slots) <= 128
            or any(not isinstance(slot, str) or not re.fullmatch(r"[a-z0-9]+/h[0-9]+", slot) for slot in slots)
            or len(set(slots)) != len(slots) or not isinstance(counts, list) or len(counts) != len(slots)):
        raise ValueError("Invalid training census schema.")
    for bands in counts:
        if (not isinstance(bands, list) or len(bands) != len(prices) + 1
                or any(not isinstance(row, list) or len(row) != 2 * len(moves) + 3
                       or any(type(count) is not int or count < 0 for count in row) for row in bands)
                or sum(map(sum, bands)) > origins):
            raise ValueError("Invalid training census counts.")
    return dict(available=True, grouping=grouping, counts=counts, origins=origins,
                release=release, data_pass=census.get("data_pass"), grouping_hash=census.get("grouping_hash"))



def finite(value):
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def inside(path, root):
    return path.resolve().is_relative_to(root)


def artifact(root, name):
    path = root / name
    if not inside(path, root):
        raise ValueError("Artifact escapes its run folder")
    return path


def is_run(path):
    return (path / "experiment.json").is_file() or (
        (path / "metrics.jsonl").is_file() and any((path / n).is_file() for n in IDENTITY_FILES)
    )


def discover(roots):
    for root in roots:
        if not root.is_dir():
            continue
        if is_run(root):
            yield root
            continue
        for child in sorted(root.iterdir()):
            if child.is_symlink() or not child.is_dir() or not inside(child, root):
                continue
            if is_run(child):
                yield child


def scalar_row(row, bar_gpt):
    step = row.get("step")
    if type(step) is not int or not 0 <= step < 2**63:
        return
    nested = row.get("metrics")
    fields = nested if isinstance(nested, dict) else row
    for key, value in fields.items():
        if key in ("step", "_step", "reported_global_step") or not finite(value):
            continue
        if bar_gpt and key.count("/") >= 4 and not key.endswith(("/comparable_close_mae", "/persistence_close_mae")):
            continue
        if len(key) <= 240:
            yield key, step, value


class Store:
    def __init__(self, path, roots):
        self.path = path
        self.roots = tuple(root.resolve() for root in roots)
        self.lock = Lock()
        self.runs = {}
        self.validation_counters = {}
        with self.connect() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS cursor(
                    run TEXT PRIMARY KEY, inode TEXT, offset INTEGER, rejected INTEGER
                );
                CREATE TABLE IF NOT EXISTS series(
                    run TEXT, key TEXT, step INTEGER, value REAL,
                    PRIMARY KEY(run, key, step)
                ) WITHOUT ROWID;
            """)
        self.updated = None
        self.error = None

    def connect(self):
        return sqlite3.connect(self.path, timeout=5)

    def refresh(self):
        runs = {}
        with self.connect() as db:
            for folder in discover(self.roots):
                if folder in runs.values():
                    continue
                run = hashlib.sha256(str(folder).encode()).hexdigest()[:20]
                runs[run] = folder
                try:
                    with db:
                        self.index(db, run, folder)
                except (OSError, ValueError):
                    # A rotated or momentarily locked source is retried without
                    # committing its last offset.
                    continue
        with self.lock:
            self.runs = runs
            self.updated = time.time()
            self.error = None

    def index(self, db, run, folder):
        journal = artifact(folder, "metrics.jsonl")
        if not journal.is_file():
            return
        bar_gpt = folder.name.lower().startswith(("phase0-", "phase1-", "phase2-", "bargpt-"))
        inode, offset, rejected = db.execute(
            "SELECT inode,offset,rejected FROM cursor WHERE run=?", (run,)).fetchone() or (None, 0, 0)
        pending = []
        with journal.open("rb") as stream:
            stat = journal.stat()
            source_id = f"{stat.st_dev}:{stat.st_ino}:{stat.st_ctime_ns if not stat.st_ino else 0}"
            if source_id != inode or stat.st_size < offset:
                db.execute("DELETE FROM series WHERE run=?", (run,))
                offset = rejected = 0
            stream.seek(offset)
            chunk = stream.read(TAIL_CHUNK)
            end = chunk.rfind(b"\n") + 1
            if not end and len(chunk) == TAIL_CHUNK:
                raise ValueError("Journal record exceeds the read budget")
            for line in chunk[:end].splitlines():
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict):
                        raise ValueError("Expected a metric object")
                except (ValueError, UnicodeError):
                    rejected += 1
                    continue
                pending.extend((run, *point) for point in scalar_row(row, bar_gpt))
                if len(pending) > 30000:
                    db.executemany("INSERT OR REPLACE INTO series VALUES (?,?,?,?)", pending)
                    pending.clear()
        db.executemany("INSERT OR REPLACE INTO series VALUES (?,?,?,?)", pending)
        db.execute("INSERT OR REPLACE INTO cursor VALUES (?,?,?,?)", (run, source_id, offset + end, rejected))

    def folder(self, run):
        with self.lock:
            return self.runs[run]

    def summaries(self):
        with self.lock:
            runs = self.runs.copy()
        result = []
        with self.connect() as db:
            for run, folder in runs.items():
                p = get_json(artifact(folder, "progress.json"))
                spec = get_json(artifact(folder, "experiment.json"))
                manifest = get_json(artifact(folder, "manifest.json"))
                receipt = get_json(artifact(folder, "checkpoint_last.proof.json"))
                indexed, rejected = db.execute("SELECT offset,rejected FROM cursor WHERE run=?", (run,)).fetchone() or (0,0)
                journal = artifact(folder, "metrics.jsonl")
                size = journal.stat().st_size if journal.is_file() else 0
                model = manifest.get("model") or {}
                updated = p.get("updated")
                state = p.get("state", "archived")
                if state == "running" and finite(updated) and time.time() - updated > 45:
                    state = "stale"
                rate, total, done = (p.get(k) for k in ("windows_per_second", "pass_origins_total", "pass_origins_done"))
                eta = max(0,total-done)/rate if state=="running" and all(map(finite,(rate,total,done))) and rate>0 else None
                result.append(dict(id=run, name=spec.get("name") or folder.name, family=spec.get("family") or (
                    "BarGPT" if folder.name.startswith(("phase0-", "phase1-", "phase2-")) else "Experiment"),
                    state=state, stage=p.get("stage"), step=p.get("step"), saved=receipt.get("step"),
                    updated=updated, indexed=indexed, journal_bytes=size, rejected=rejected,
                    dataset=(model.get("data") or {}).get("hash") if isinstance(model,dict) else None,
                    revision=manifest.get("execution_source") or spec.get("revision") or (
                        manifest.get("source") if manifest.get("progress_unit") == "bars" else None),
                    progress_unit="bars" if manifest.get("progress_unit") == "bars" else "origins",
                    pass_index=p.get("epoch"), passes=p.get("epochs"), fraction=p.get("pass_fraction"),
                    rate=rate, pass_eta=eta, origins=p.get("done")))
        return sorted(result,key=lambda item: (item["state"] != "running", item["name"]))

    def reports(self, run):
        folder = self.folder(run)
        result = []
        for path in sorted(folder.glob("*.json")):
            name = path.name
            if not REPORT_NAME.fullmatch(name):
                continue
            path = artifact(folder, name)
            try:
                report = report_status(path, path.stat().st_mtime_ns)
            except FileNotFoundError:
                continue
            if not report:
                continue
            scope = report.get("scope") or ("development" if name.startswith("development") else
                    "training" if name.startswith("training") else "validation" if name.startswith("validation") else "evaluation")
            result.append(dict(id=name, scope=scope, step=report.get("step"), origins=report.get("origins"),
                               sessions=report.get("sessions"), loss=report.get("loss")))
        return sorted(result, key=lambda row: (row["step"] if type(row["step"]) is int else -1, row["id"]), reverse=True)

    def report(self, run, name):
        if not REPORT_NAME.fullmatch(name):
            raise KeyError(name)
        data = get_json(artifact(self.folder(run), name))
        if not data:
            raise KeyError(name)
        return data

    def training_distribution(self, run):
        folder = self.folder(run)
        path = artifact(folder, "training-target-distribution-v2.json")
        try:
            stamp = path.stat().st_mtime_ns
        except FileNotFoundError:
            return {"available": False}
        manifest = get_json(artifact(folder, "manifest.json"))
        model = manifest.get("execution_model") or manifest.get("model") or {}
        return training_distribution_document(path, stamp, (model.get("data") or {}).get("hash"))

    def status(self, run):
        folder = self.folder(run)
        progress = get_json(artifact(folder, "progress.json"))
        manifest = get_json(artifact(folder, "manifest.json"))
        checkpoint = get_json(artifact(folder, "checkpoint_last.proof.json"))
        reports = {}
        for scope, name in (("development", "development-latest.json"), ("validation", "validation-final.json")):
            path = artifact(folder, name)
            try:
                reports[scope] = report_status(path, path.stat().st_mtime_ns)
            except FileNotFoundError:
                continue
        step, epoch, epochs, updated = (progress.get(key) for key in ("step", "epoch", "epochs", "updated"))
        stage = progress.get("stage")
        active = progress.get("state") == "running" and finite(updated) and time.time() - updated <= 45
        total, done = (progress.get(key) for key in ("pass_origins_total", "pass_origins_done"))
        left = max(0, total - done) if finite(total) and total > 0 and finite(done) else None
        fraction = done / total if left is not None else progress.get("pass_fraction")
        full = ((epoch - 1 + fraction) / epochs
                if all(map(finite, (epoch, epochs, fraction))) and epochs > 0 else None)
        completed_epochs = (max(0, min(epochs, epoch - 1 + int(finite(fraction) and fraction >= 1)))
                            if finite(epoch) and finite(epochs) and epochs > 0 else None)
        if progress.get("state") == "complete":
            full = fraction = 1.0
            completed_epochs = epochs
        rates = [rate for index, rate in self.recent(run, "train/origins_per_second")[:25]
                 if finite(step) and 0 <= step - index <= 1000 and rate > 0]
        live = progress.get("windows_per_second")
        typical = median(rates) if len(rates) >= 5 else live

        def eta(count, rate):
            return count / rate if active and finite(count) and finite(rate) and rate > 0 else None

        remaining = left + total * max(0, epochs - epoch) if left is not None and finite(epoch) and finite(epochs) else None
        cadence = (manifest.get("arguments") or {}).get("validation_every")
        next_step = ((step // cadence) + 1) * cadence if active and finite(step) and finite(cadence) and cadence > 0 else None
        origin_rows = self.recent(run, "train/origins")[:25] if next_step is not None else []
        dev_eta = None
        if len(origin_rows) >= 5 and 0 <= step - origin_rows[0][0] <= 1000:
            latest, oldest = origin_rows[0], origin_rows[-1]
            if latest[0] > oldest[0] and latest[1] >= oldest[1]:
                dev_eta = eta((next_step-step) * (latest[1]-oldest[1]) / (latest[0]-oldest[0]), typical)

        latest = max(reports.items(), key=lambda item: item[1].get("step") or -1, default=(None, {}))
        final = reports.get("validation", {})
        model = manifest.get("model")
        data = (model.get("data") or {}) if isinstance(model, dict) else {}
        target_policy = model.get("relative_targets") if isinstance(model, dict) else None
        schedule = model.get("schedule") if isinstance(model, dict) else None
        split = [row for row in data.get("split_counts", []) if row.get("split") == 1]
        n_sessions = sum(row.get("sessions",0) for row in split) if split else final.get("sessions")
        n_origins = sum(row.get("eligible",0) for row in split) if split else final.get("origins")
        bar_run = manifest.get("progress_unit") == "bars"
        validation_total = progress.get("validation_total", n_origins) if bar_run else n_sessions
        counter = ((progress.get("validation_done"), validation_total) if bar_run else
                   (progress.get("validation_sessions"), progress.get("validation_done")))
        cycle = (epoch, step) if active and stage == "full validation" else None
        with self.lock:
            previous_cycle, previous_counter, confirmed = self.validation_counters.get(run, (None, None, None))
            if cycle != previous_cycle:
                confirmed = None
            if cycle and previous_counter is not None and counter != previous_counter:
                confirmed = counter[0]
            self.validation_counters[run] = (cycle, counter, confirmed)
        val_state = "complete" if finite(epoch) and final.get("data_pass") == epoch else "running" if cycle else "pending"
        result = dict(
            overall=full, completed_epochs=completed_epochs, pass_index=epoch, epochs=epochs,
            pass_fraction=fraction, pass_total=total, pass_done=done, origins_left=left,
            pass_eta=eta(left,typical), live_eta=eta(left,live), run_eta=eta(remaining,typical),
            train_live=live, train_median=median(rates) if len(rates)>=5 else None,
            loss=progress.get("loss"), lr=progress.get("learning_rate"), gpu=progress.get("gpu_util"),
            gpu_mib=progress.get("gpu_memory_mib"), power=progress.get("gpu_power_w"),
            next_step=next_step, next_eta=dev_eta, saved=checkpoint.get("step"), updated=updated,
            eval_scope=latest[0], evaluation=latest[1], eval_eta=eta(n_origins,latest[1].get("origins_per_second")),
            validation_state=val_state, validation_sessions=n_sessions,
            validation_total=validation_total,
            validation_done=(counter[0] if bar_run else confirmed) if val_state=="running" else None,
            progress_unit="bars" if bar_run else "origins",
            preparation=({"done": progress.get("preparation_done"), "total": progress.get("preparation_total"),
                          "rate": progress.get("preparation_rate")}
                         if bar_run and stage == "Preparing bar pools" else None),
            target_policy=target_policy,
            lr_schedule=schedule if target_policy or bar_run else None,
        )
        return result

    def detail(self, run, kind, *, scope=None, step=None, horizon=None, price=None, move=None,
               instrument=None, limit=20000, include_horizons=False):
        folder = self.folder(run)
        name = DETAIL_NAMES[kind]
        candidates = [name]
        if scope in DETAIL_SCOPES:
            candidates.insert(0, name.removesuffix(".json") + f"-{scope}.json")
        for filename in candidates:
            path = artifact(folder, filename)
            try:
                info = path.stat()
            except FileNotFoundError:
                continue
            data = detail_document(path, info.st_mtime_ns, info.st_size)
            if (scope is not None and data.get("scope") not in (None, scope) or
                    step is not None and data.get("step") not in (None, step)):
                continue
            rows = data.get("rows")
            if not isinstance(rows, list):
                continue
            selected = []
            horizons = set()
            for row in rows:
                if (not isinstance(row, dict)
                        or scope is not None and row.get("scope") not in (None, scope)
                        or step is not None and row.get("step") not in (None, step)):
                    continue
                row_horizon = row.get("horizon")
                if include_horizons and isinstance(row_horizon, str):
                    horizons.add(row_horizon)
                if (horizon is not None and row_horizon not in (None, horizon)
                        or instrument is not None and row.get("instrument_key", row.get("ticker")) != instrument
                        or price is not None and row.get("price_band") != price
                        or move is not None and row.get("move_bin") != move
                        or filename != name and kind == "tickers" and price is None and "price_band" in row):
                    continue
                selected.append(row)
            result = dict(available=True, rows=selected[:limit], schema=data.get("schema"), step=data.get("step"),
                          truncated=limit is not None and len(selected)>limit)
            if include_horizons:
                result["horizons"] = sorted(horizons)
            return result
        return dict(available=False, rows=[], truncated=False)

    def ticker_page(self, run, *, page, size, sort, descending, filters, **selection):
        if sort not in TICKER_COLUMNS or not 1 <= size <= 200 or page < 1:
            raise ValueError("Invalid table parameters")
        document = self.detail(run, "tickers", limit=None, include_horizons=True, **selection)
        rows = document.pop("rows")
        for column, query in filters.items():
            if column in ("ticker", "horizon"):
                term = query.casefold()
                rows = [row for row in rows if term in str(row.get(column, "")).casefold()
                        or column == "ticker" and term in str(row.get("instrument_key") or "").casefold()]
                continue
            match = re.fullmatch(r"(<=|>=|<|>|=)?\s*(-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)", query)
            if not match:
                raise ValueError(f"Use a number or a comparison for {column}")
            import operator
            compare = {"<":operator.lt, ">":operator.gt, "<=":operator.le,
                       ">=":operator.ge, "=":operator.eq}[match[1] or "="]
            bound = float(match[2])
            rows = [row for row in rows if finite(row.get(column)) and compare(row[column], bound)]
        present = [row for row in rows if row.get(sort) is not None]
        missing = [row for row in rows if row.get(sort) is None]
        present.sort(key=lambda row: (row["ticker"], row.get("horizon") or "", str(row.get("instrument_key") or "")))
        present.sort(key=lambda row: row[sort].casefold() if isinstance(row[sort], str) else row[sort],
                     reverse=descending)
        start = (page-1)*size
        return dict(document, total=len(rows), rows=(present+missing)[start:start+size])

    def forecast_path(self, run, scope, step, identity, timeframe, *, block=False, include_context=True,
                      side="trade", linked_origins=()):
        from candles import SIDE_OFFSETS, chart, load_forecast_paths

        if scope not in DETAIL_SCOPES:
            raise KeyError(scope)
        if linked_origins and (not block or timeframe != "all" or len(linked_origins) > 64):
            raise ValueError("Invalid forecast block origin selection")
        folder = self.folder(run)
        archive = artifact(folder, f"forecast-paths-{scope}.npz")
        try:
            info = archive.stat()
            archived_step, paths = load_forecast_paths(archive, info.st_mtime_ns, info.st_size)
        except FileNotFoundError:
            archived_step = None
        if archived_step != step:
            path = artifact(folder, f"forecast-paths-{scope}.json")
            info = path.stat()
            document = detail_document(path, info.st_mtime_ns, info.st_size)
            if document.get("step") != step:
                raise KeyError("Forecast paths belong to another evaluation")
            paths = document["paths"]
        saved = paths[identity]
        manifest = get_json(artifact(folder, "manifest.json"))
        source = manifest.get("arguments", {}).get("unique_release")
        if not source:
            raise KeyError("Certified release")
        certificate = Path(source).resolve()
        if certificate.name != "certificate.json" or not any(inside(certificate, root) for root in self.roots):
            raise ValueError("Certified release is outside the configured roots")
        release = get_json(certificate)
        model_data = manifest.get("execution_model", {}).get("data", {})
        if not release or release.get("hash") != model_data.get("parent_hash", model_data.get("hash")):
            raise ValueError("Certified release identity differs")
        frames = chart(certificate.parent, saved, timeframe, block=block, include_context=include_context, side=side)
        if not linked_origins:
            return frames
        # Resolve every requested path from the same archive generation. A
        # rolling writer can publish a new step while this response is built.
        selected = {key: paths[key] for key in dict.fromkeys(linked_origins)}
        if any((path["session"], path["sha"]) != (saved["session"], saved["sha"])
               for path in selected.values()):
            raise ValueError("Forecast origins must belong to the same certified block")
        return dict(frames=frames, paths={
            key: {side: chart(certificate.parent, path, timeframe, include_context=False, side=side)
                  for side in SIDE_OFFSETS}
            for key, path in selected.items()
        })

    def keys(self, run):
        self.folder(run)
        with self.connect() as db:
            return [key for key, in db.execute("SELECT DISTINCT key FROM series WHERE run=? ORDER BY key", (run,))]

    def points(self, run, key):
        self.folder(run)
        with self.connect() as db:
            where = "FROM series WHERE run=? AND key=?"
            start = db.execute("SELECT step,value "+where+" ORDER BY step LIMIT 1601", (run,key)).fetchall()
            if len(start) <= 1600:
                return start
            last = db.execute("SELECT step,value "+where+" ORDER BY step DESC LIMIT 1", (run,key)).fetchone()
            first = start[0]
            width = max(1,(last[0]-first[0]+749)//750)
            # SQLite associates the bare step with the row supplying the sole
            # MIN/MAX aggregate. Only extrema leave the database.
            reduced = [first,last]
            for aggregate in ("min","max"):
                reduced.extend(db.execute(f"SELECT step,{aggregate}(value) "+where+" GROUP BY (step-?)/?",
                                          (run,key,first[0],width)))
            return sorted(set(reduced))

    def recent(self, run, key):
        self.folder(run)
        with self.connect() as db:
            return db.execute("SELECT step,value FROM series WHERE run=? AND key=? ORDER BY step DESC LIMIT 100",
                              (run, key)).fetchall()

    def training_activity(self, run):
        self.folder(run)
        with self.connect() as db:
            return db.execute("""
                WITH latest AS (
                    SELECT run, step, value FROM series WHERE run=? AND key='train/loss'
                    ORDER BY step DESC LIMIT 5
                )
                SELECT latest.step, latest.value, rate.value, lr.value, origins.value
                FROM latest
                LEFT JOIN series rate ON rate.run=latest.run AND rate.step=latest.step
                    AND rate.key='train/origins_per_second'
                LEFT JOIN series lr ON lr.run=latest.run AND lr.step=latest.step AND lr.key='train/learning_rate'
                LEFT JOIN series origins ON origins.run=latest.run AND origins.step=latest.step
                    AND origins.key='train/origins'
                ORDER BY latest.step DESC
            """, (run,)).fetchall()
