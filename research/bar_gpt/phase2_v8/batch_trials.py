"""Replay the same origins while varying effective optimizer batch size."""
import gc
import json
from statistics import mean

import torch

from ..phase2_v5 import run_train as shared
from ..phase2_v5.model import NAMES
from ..phase2_v6.mixed_data import MixedRelease
from .data import FormingSession
from .model import FormingEvaluation, FormingGradients


def accuracy(report):
    """Use comparable close error relative to persistence, equally by horizon family."""
    future = {}
    direction = {}
    forming = {}
    forming_direction = {}
    for frame in NAMES:
        stem = f"{frame}/h01/trade/"
        future[frame] = report[stem+"comparable_close_mae"] / report[stem+"persistence_close_mae"]
        direction[frame] = report[stem+"from_last_1bp/balanced_accuracy_pct"]
        if frame == "1s":
            continue
        model, baseline = 0., 0.
        class_totals, class_hits = [0., 0.], [0., 0.]
        for bucket in range(1, 6):
            stem = f"forming/{frame}/lead{bucket}/trade/"
            count = report[stem+"pairs"]
            if count:
                model += report[stem+"comparable_close_mae"] * count
                baseline += report[stem+"persistence_close_mae"] * count
                for i, name in enumerate(("down","up")):
                    population = report[stem+name+"_pairs"]
                    if population:
                        class_totals[i] += population
                        class_hits[i] += report[stem+name+"_recall_pct"] * population
        if baseline <= 0:
            raise ValueError(f"Forming {frame} lacks a comparable persistence baseline")
        forming[frame] = model / baseline
        forming_direction[frame] = mean(hits/count for hits, count in zip(class_hits, class_totals) if count)
    return dict(score=.5*(mean(future.values())+mean(forming.values())), future=future,
                forming=forming, direction=direction, forming_direction=forming_direction)


def select(rows):
    best = min(rows, key=lambda row: row["quality"]["score"])
    reference = best["quality"]
    # A small normalized error difference alone is too weak to justify a
    # slower configuration. Also protect each timeframe and future direction.
    eligible = [row for row in rows
                if row["quality"]["score"] <= 1.005*reference["score"]
                and all(row["quality"][scope][frame] <= 1.02*value
                        for scope in ("future", "forming") for frame, value in reference[scope].items())
                and all(row["quality"][scope][frame] >= value-1
                        for scope in ("direction", "forming_direction") for frame, value in reference[scope].items())]
    return max(eligible, key=lambda row: row["training"]["origins_per_second"])


def run(args, units, teacher, model, optimizer, saved, batches, groups):
    """Hold checkpoint, RNG, chronological split, and exact shuffled rows fixed."""
    args.forecast_evidence = False
    args.resume_split_cursor = tuple(saved["cursor"])
    warm = MixedRelease(units,args.mixed_sessions,args.batch_size).order_for_pass(saved["pass_index"])
    shared.train_pass(args, warm, teacher, model, optimizer, saved["contract"], saved=saved,
                      session_type=FormingSession, gradients_type=FormingGradients, update_limit=12)
    gc.collect()
    torch.cuda.empty_cache()
    reference_cursor = None
    rows, failures = [], []
    for size in batches:
        args.batch_size = size
        active = MixedRelease(units,args.mixed_sessions,size).order_for_pass(saved["pass_index"])
        if shared.candidate_prefix(active, *saved["cursor"]) != saved["schedule_candidates"]:
            raise ValueError("The batch arm changed traversal")
        torch.cuda.reset_peak_memory_stats()
        try:
            train = shared.train_pass(args, active, teacher, model, optimizer, saved["contract"], saved=saved,
                                      session_type=FormingSession, gradients_type=FormingGradients,
                                      group_limit=groups)
            cursor = (train["cursor"], train["interval_origins"])
            if not train["interval_origins"] or reference_cursor is not None and cursor != reference_cursor:
                raise ValueError("Batch arms trained on different origin coverage")
            reference_cursor = cursor
            engine = FormingEvaluation(model, teacher, args)
            report = shared.evaluate(units, model, teacher, args, 0, evaluation=engine, session_type=FormingSession)
            del engine
            if report is None or rows and report["origins"] != rows[0]["evaluation"]["origins"]:
                raise ValueError("Batch arms evaluated on different origins")
            info = dict(batch_size=size, workers=args.workers, lanes=args.session_lanes, training=train,
                        quality=accuracy(report), evaluation={k:report[k] for k in
                            ("origins","seconds","origins_per_second","loss","nonfinite")},
                        peak_reserved_bytes=torch.cuda.max_memory_reserved())
            shared.write_json(args.output/f"evaluation-batch-{size}.json", report)
            rows.append(info)
        except torch.OutOfMemoryError as error:
            info = dict(batch_size=size, error=str(error).splitlines()[0])
            failures.append(info)
        print(json.dumps(info), flush=True)
        gc.collect()
        torch.cuda.empty_cache()
    if not rows:
        raise RuntimeError("No matched batch-size arm completed")
    shared.write_json(args.output/"forming-profile.json", dict(
        parent=saved["contract"]["warm_start"], source=args.source_revision, groups=groups,
        rows=rows, failures=failures, selected=select(rows)))
