"""Read-only experiment adapters and a restart-safe scalar journal index."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time

REPORT_NAME = re.compile(r"^(development-latest|training-sample-latest|validation-(?:final|pass-[0-9]+|[0-9]+)|evaluation-[a-zA-Z0-9_-]+)\.json$")
DETAIL_NAMES = {"tickers": "ticker-metrics.json", "forecasts": "forecast-examples.json"}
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
                    revision=manifest.get("execution_source") or spec.get("revision"),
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
            report = get_json(artifact(folder, name))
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

    def detail(self, run, kind):
        data = get_json(artifact(self.folder(run), DETAIL_NAMES[kind]))
        rows = data.get("rows")
        return dict(available=isinstance(rows,list), rows=rows[:20000] if isinstance(rows,list) else [],
                    schema=data.get("schema"), truncated=isinstance(rows,list) and len(rows)>20000)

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
