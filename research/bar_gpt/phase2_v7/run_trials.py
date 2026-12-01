"""Profile and compare the four V7 causal anchor policies, one GPU arm at a time."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
from functools import partial
import gc
import json
from math import ceil, log
from pathlib import Path
import time

import numpy as np
import polars as pl
import torch

from ..phase2_v5 import run_train as v5
from ..phase2_v5.model import NAMES
from ..phase2_v6.eligible_data import load_eligible_release
from ..phase2_v6.mixed_data import MixedRelease
from ..phase2_v6.run_eligible import laptop_preflight, parent_state, train_state
from .data import JointSession, SampleRelease
from .model import JointForecast
from .train import JointEvaluation, JointGradients


POLICIES = (("shared", "local"), ("shared", "shared"), ("local", "shared"), ("local", "local"))
SEED = 169721


def cohort(base, rows, cap):
    full = dict(zip(rows["ordinal"].to_list(), rows["eligible"].to_list()))
    rows = rows.with_columns(pl.col("eligible").clip(upper_bound=cap)).with_columns(
        pl.col("eligible").alias("candidates"))
    return SampleRelease(base.root, rows, base.index, base.locality, full)


def populations(base):
    train = base.rows.filter(pl.col("split") == 0).sample(n=64, seed=SEED, shuffle=True)
    valid = base.rows.filter(pl.col("split") == 1).with_columns(
        pl.col("path").str.split("/").list.get(2).alias("instrument"))
    tickers = valid["instrument"].unique().sort().to_list()
    np.random.default_rng(SEED).shuffle(tickers)
    first = valid.filter(pl.col("instrument").is_in(tickers[::2]))
    second = valid.filter(pl.col("instrument").is_in(tickers[1::2]))
    dev = first.sample(n=min(48, len(first)), seed=SEED, shuffle=True)
    audit = second.sample(n=min(48, len(second)), seed=SEED + 1, shuffle=True)
    return cohort(base, train, 1536), cohort(base, dev, 768), cohort(base, audit, 768)


def summarize(report):
    frames = {}
    activity_names = ("trade_size", "trade_count", "bid_size", "bid_count", "ask_size", "ask_count")
    for frame in NAMES:
        root = f"{frame}/h01/"
        frames[frame] = dict(
            mae=report[root+"trade/comparable_close_mae"],
            persistence=report[root+"trade/persistence_close_mae"],
            activity={name: report.get(root+name+"/mae") for name in activity_names},
            down=report.get(root+"trade/from_last_1bp/down_recall_pct"),
            up=report.get(root+"trade/from_last_1bp/up_recall_pct"))
    close = {scope: {key.split("/")[-1]: value for key, value in report.items()
                    if key.startswith(f"close_trial/{scope}/")}
             for scope in ("all", "exact_1s", "later_observed")}
    return dict(frames=frames, close=close, loss=report["loss"], origins=report["origins"],
                nonfinite=report["nonfinite"], negative_activity=report["negative_activity"],
                score=float(np.mean([log(row["mae"]/row["persistence"]) for row in frames.values()])),
                worst_mae_ratio=max(row["mae"]/row["persistence"] for row in frames.values()))


def evaluate(args, model, cohort, factory):
    report = v5.evaluate(cohort, model, model.teacher, args, 0, session_type=factory,
                         evaluation=JointEvaluation(model, model.teacher, args))
    if report is None:
        raise InterruptedError("V7 evaluation stopped")
    return report


def fresh(args, teacher, parent, precision):
    torch.manual_seed(SEED)
    model = JointForecast(teacher, parent["model"]).cuda()
    model.set_precision(precision)
    optimizer = torch.optim.AdamW((p for p in model.parameters() if p.requires_grad),
                                 lr=args.learning_rate, fused=True)
    return model, optimizer


def update(args, train, model, optimizer, binding, factory, deadline):
    active = MixedRelease(train, args.mixed_sessions, args.batch_size).order_for_pass(0)
    expected = sum(ceil(n/args.batch_size) for n in train.rows["eligible"])
    args.pass_origins_total = train.train_eligible
    saved = train_state(model, optimizer, binding)
    profile = v5.train_pass(args, active, model.teacher, model, optimizer, binding, saved=saved,
                            session_type=factory, gradients_type=JointGradients,
                            update_limit=expected, deadline=deadline)
    if profile["updates"] != expected or profile["interval_origins"] != train.train_eligible:
        raise InterruptedError(f"V7 incomplete arm {profile['updates']}/{expected}")
    return profile


def profile(args, train, dev, teacher, teacher_state, parent):
    tiny = cohort(train, train.rows.head(8), 512)
    tiny.full_counts = train.full_counts
    valid = cohort(dev, dev.rows.head(8), 256)
    valid.full_counts = dev.full_counts
    options = (("fp32", 128), ("bf16", 128), ("bf16", 256), ("bf16", 512))
    factory = partial(JointSession, price="shared", activity="local")
    rows = []
    for precision, batch in options:
        gc.collect()
        torch.cuda.empty_cache()
        args.batch_size = batch
        teacher.load_state_dict(teacher_state)
        model, optimizer = fresh(args, teacher, parent, precision)
        before = summarize(evaluate(args, model, valid, factory))
        torch.cuda.reset_peak_memory_stats()
        train_profile = update(args, tiny, model, optimizer, {}, factory, time.monotonic()+135)
        rows.append(dict(precision=precision, batch=batch, training=train_profile, initial=before))
        v5.write_json(args.output/"profile.json", dict(options=rows))
        del model, optimizer
    reference = rows[0]["initial"]["close"]["all"]["model_mae"]
    eligible = [row for row in rows if row["initial"]["close"]["all"]["model_mae"] <= 1.015*reference]
    best = max(eligible, key=lambda row: row["training"]["origins_per_second"])
    v5.write_json(args.output/"profile.json", dict(options=rows, selected=best))
    return best["precision"], best["batch"]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--parent", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--arm-seconds", type=int, default=420)
    opt = cli.parse_args()
    if not 120 <= opt.arm_seconds <= 1800:
        cli.error("Arm deadline must be between 120 and 1800 seconds")
    root = opt.output.resolve()
    config, parent, provenance = parent_state(opt.parent.resolve())
    source = config["execution_model"]
    args = argparse.Namespace(**config["arguments"])
    for key in ("unique_release", "eligibility", "teacher", "calibration"):
        setattr(args, key, Path(getattr(args, key)).resolve())
    args.output, args.source_revision, args.resume = root, opt.source_revision, None
    args.passes = 1
    args.learning_rate = args.fixed_learning_rate = 3e-5
    args.workers, args.session_lanes = 8, 2
    args.profile_sessions, args.component_logging, args.forecast_evidence = 0, False, False
    args.loss_weights = v5.LossWeights(**source["loss_weights"])
    args.consistency_weight = source["cross_timeframe"]["weight"]
    laptop_preflight(args)
    with v5.lease(root):
        torch.set_num_threads(1)
        torch.set_float32_matmul_precision("highest")
        teacher, receipt = v5.teacher_for(args)
        teacher_state = {k: v.detach().cpu().clone() if torch.is_tensor(v) else v
                         for k, v in teacher.state_dict().items()}
        base, release, _ = load_eligible_release(args.unique_release, args.eligibility, args.locality)
        with closing(base.index):
            if (receipt != source["teacher"] or release["hash"] != source["data"]["parent_hash"]
                    or base.index.seal["hash"] != source["data"]["eligibility"]):
                raise ValueError("V7 requires the parent's certified data and bar initialization")
            train, dev, audit = populations(base)
            samples = {key: part.rows.select("path", "sha", "eligible").to_dicts()
                       for key, part in (("train",train),("development",dev),("audit",audit))}
            v5.write_json(root/"cohorts.json", samples)
            binding = dict(version="phase2-v7-joint-origin-ratios", source=opt.source_revision,
                           initialization=provenance, teacher=receipt, data=source["data"],
                           sampling_sha256=v5.digest(samples), seed=SEED, lr=args.learning_rate,
                           optimizer="fresh AdamW", loss_weights=vars(args.loss_weights),
                           cross_timeframe=source["cross_timeframe"])
            precision, args.batch_size = profile(args, train, dev, teacher, teacher_state, parent)
            comparison = dict(parent=provenance, data=binding["data"]["hash"], sampling=binding["sampling_sha256"],
                              precision=precision, batch_size=args.batch_size, arms={}, complete=False)
            for price, activity in POLICIES:
                if (root/"STOP").exists():
                    raise InterruptedError("V7 campaign stopped")
                deadline = time.monotonic() + opt.arm_seconds
                name = f"price-{price}-activity-{activity}"
                args.output = root / name
                args.output.mkdir()
                gc.collect()
                torch.cuda.empty_cache()
                teacher.load_state_dict(teacher_state)
                model, optimizer = fresh(args, teacher, parent, precision)
                factory = partial(JointSession, price=price, activity=activity)
                contract = dict(binding, price_anchor=price, activity_anchor=activity,
                                precision=precision, batch_size=args.batch_size)
                manifest = dict(model=contract, execution_model=contract, execution_source=opt.source_revision,
                                arguments=vars(args), panel_title=f"Phase 2 V7 · {name}", reporting="local")
                v5.write_json(args.output/"manifest.json", json.loads(json.dumps(manifest, default=str)))
                reporter = v5.Reporter(args.output, manifest, mode="disabled", project="disabled", upload_files=False)
                try:
                    reporter.update(stage="development validation before training", step=0)
                    initial = evaluate(args, model, dev, factory)
                    v5.write_json(args.output/"development-initial.json", dict(step=0, **initial))
                    reporter.log(v5.report_metrics(initial, "development/"), 0)
                    reporter.update(stage="training", step=0)
                    torch.cuda.reset_peak_memory_stats()
                    profile_result = update(args, train, model, optimizer, contract, factory, deadline - 35)
                    for part in (model.teacher.stem, model.teacher.blocks, model.teacher.readout,
                                 model.teacher.decoder, model.net.temporal, model.net.head):
                        if not any(p.grad is not None and bool(p.grad.abs().sum()) for p in part.parameters()):
                            raise ValueError("Joint gradient path is inactive")
                    step = profile_result["updates"]
                    reporter.log({"train/loss": profile_result["last_loss"],
                                  "train/origins_per_second": profile_result["origins_per_second"]}, step)
                    reporter.update(stage="development validation", step=step)
                    end = evaluate(args, model, dev, factory)
                    if time.monotonic() > deadline:
                        raise TimeoutError("V7 arm missed its evaluation deadline")
                    v5.write_json(args.output/"development-latest.json", dict(step=step, **end))
                    reporter.log(v5.report_metrics(end, "development/"), step)
                    state = model.state_dict()
                    # The shared writer validates model tensors for finiteness.
                    # Preserve versioned bar-transform state separately.
                    tensors = {key:value for key, value in state.items() if torch.is_tensor(value)}
                    extra = {key:value for key, value in state.items() if not torch.is_tensor(value)}
                    v5.save_checkpoint(args.output/"checkpoint_last.pt", dict(
                        contract=contract, model=tensors, model_extra=extra, optimizer=optimizer.state_dict(),
                        rng=v5.rng_state(), cursor=profile_result["cursor"], step=step))
                    comparison["arms"][name] = dict(initial=summarize(initial), development=summarize(end),
                                                     training=profile_result)
                    v5.write_json(root/"comparison.json", comparison)
                    reporter.finish("complete")
                    print(name, json.dumps(comparison["arms"][name]["development"]["close"]["all"]), flush=True)
                except BaseException as error:
                    reporter.finish("failed", repr(error))
                    raise
                finally:
                    del model, optimizer
            traversals = {(row["training"]["interval_origins"], row["training"]["updates"], tuple(row["training"]["cursor"]))
                          for row in comparison["arms"].values()}
            if len(traversals) != 1:
                raise ValueError("V7 trial traversal differed by policy")
            winner = min(comparison["arms"], key=lambda name: comparison["arms"][name]["development"]["score"])
            args.output = root / winner
            contract = json.loads((args.output/"manifest.json").read_text())["execution_model"]
            factory = partial(JointSession, price=contract["price_anchor"], activity=contract["activity_anchor"])
            teacher.load_state_dict(teacher_state)
            model, optimizer = fresh(args, teacher, parent, precision)
            winner_state = v5.load_checkpoint(args.output/"checkpoint_last.pt", contract)
            model.load_state_dict({**winner_state["model"], **winner_state["model_extra"]})
            final = evaluate(args, model, audit, factory)
            v5.write_json(args.output/"evaluation-audit.json", dict(step=winner_state["step"], scope="audit", **final))
            comparison.update(winner=winner, audit=summarize(final), complete=True)
            v5.write_json(root/"comparison.json", comparison)


if __name__ == "__main__":
    main()
