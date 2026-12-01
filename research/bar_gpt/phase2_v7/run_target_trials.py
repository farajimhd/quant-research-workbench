"""Compare V7 target anchors while retaining V6 cached inputs and checkpoints."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
from functools import partial
import gc
import json
from math import ceil
from pathlib import Path
import time

import polars as pl
import torch

from ..phase2_v5 import run_train as v5
from ..phase2_v6.close_trials import CloseTrialEvaluation, CloseTrialGradients, QuoteForecast, QuoteSession
from ..phase2_v6.eligible_data import load_eligible_release
from ..phase2_v6.mixed_data import MixedRelease
from ..phase2_v6.relative_targets import center_readout, output_layout
from ..phase2_v6.run_eligible import laptop_preflight, parent_state, train_state
from ..v5.checkpoint_transition_v1 import state_hash
from .run_trials import POLICIES, SEED, cohort, populations, summarize
from .target_only import TargetSession, TargetEvaluation, TargetGradients


CONTROL = "v6-control"


def configure(args, teacher, parent, policy):
    torch.manual_seed(SEED)
    model = QuoteForecast(v5.Forecast()).cuda()
    model.load_state_dict(parent["model"])
    if policy:
        center_readout(model, teacher, output_layout("raw-ratio", "coord-ratio"))
        session = partial(TargetSession, price=policy[0], activity=policy[1])
        evaluation, gradients = TargetEvaluation, TargetGradients
    else:
        session = partial(QuoteSession, midpoint=True)
        evaluation, gradients = CloseTrialEvaluation, CloseTrialGradients
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.learning_rate, fused=True)
    return model, optimizer, session, evaluation, gradients


def evaluate(args, units, teacher, model, session, engine):
    report = v5.evaluate(units, model, teacher, args, 0, session_type=session,
                         evaluation=engine)
    if report is None:
        raise InterruptedError("Target-only evaluation stopped")
    report["negative_activity"] = sum(v for key, v in report.items()
                                      if key.startswith("trial/activity/") and key.endswith("/negative"))
    return report


def train_pass(args, train, model, teacher, optimizer, contract, saved, session, gradients, deadline):
    index = saved["pass_index"]
    active = MixedRelease(train, args.mixed_sessions, args.batch_size).order_for_pass(index)
    expected = sum(ceil(n/args.batch_size) for n in train.rows["eligible"])
    args.pass_origins_total = train.train_eligible
    result = v5.train_pass(args, active, teacher, model, optimizer, contract, saved=saved,
                           session_type=session, gradients_type=gradients,
                           update_limit=expected, deadline=deadline)
    if (result["interval_origins"] != train.train_eligible or
            result["updates"] != saved["step"] + expected):
        raise InterruptedError("Target-only arm stopped before its matched boundary")
    return result


def checkpoint(model, optimizer, contract, progress, index):
    return dict(contract=contract, model=model.state_dict(), optimizer=optimizer.state_dict(),
                rng=v5.rng_state(), step=progress["updates"], windows=progress["origins"],
                pass_index=index, cursor=(0, 0), pass_origins=0, schedule_candidates=0, best=float("inf"))


def run_arm(root, args, name, policy, teacher, parent, binding, opt, train, dev):
    args.output = root / name
    args.output.mkdir()
    model, optimizer, session, evaluator, gradient = configure(args, teacher, parent, policy)
    contract = dict(binding, anchor_policy=policy, name=name)
    manifest = dict(model=contract, execution_model=contract, execution_source=opt.source_revision,
                    arguments=vars(args), panel_title=f"Phase 2 V7 targets · {name}", reporting="local")
    # JSON also freezes the list/tuple representation used in checkpoint binding.
    manifest = json.loads(json.dumps(manifest, default=str))
    contract = manifest["model"]
    v5.write_json(args.output/"manifest.json", manifest)
    reporter = v5.Reporter(args.output, manifest, mode="disabled", project="disabled", upload_files=False)
    state = train_state(model, optimizer, contract)
    engine = evaluator(model, teacher, args)
    points, passes = {}, []
    deadline = time.monotonic() + opt.arm_seconds
    try:
        for index in range(opt.passes+1):
            if (root/"STOP").exists():
                raise InterruptedError("Target-only trial stopped")
            if index:
                reporter.update(stage="training", step=state["step"], epoch=index, epochs=opt.passes)
                torch.cuda.reset_peak_memory_stats()
                profile = train_pass(args, train, model, teacher, optimizer, contract, state,
                                     session, gradient, deadline - 30)
                state = checkpoint(model, optimizer, contract, profile, index)
                v5.save_checkpoint(args.output/"checkpoint_last.pt", state)
                passes.append(profile)
                reporter.log({"train/loss":profile["last_loss"],
                              "train/origins_per_second":profile["origins_per_second"],
                              "train/origins":profile["origins"]}, state["step"])
            if index in (0, 1, opt.passes):
                reporter.update(stage="development validation", step=state["step"])
                report = evaluate(args, dev, teacher, model, session, engine)
                if time.monotonic() > deadline:
                    raise TimeoutError("Target-only evaluation exceeded deadline")
                result = dict(step=state["step"], data_pass=index, **report)
                v5.write_json(args.output/f"development-{index:02d}.json", result)
                v5.write_json(args.output/"development-latest.json", result)
                reporter.log(v5.report_metrics(report, "development/"), state["step"])
                points[str(index)] = summarize(report)
                v5.write_json(args.output/"trial.json", dict(points=points, passes=passes))
        reporter.finish("complete")
    except BaseException as error:
        reporter.finish("failed", repr(error))
        raise
    return dict(points=points, passes=passes)


def verify_frozen(teacher, receipt):
    if any(p.grad is not None or p.requires_grad for p in teacher.parameters()):
        raise ValueError("Target-only trials must keep all V6 bar weights frozen")
    if state_hash(teacher.state_dict()) != receipt:
        raise ValueError("Frozen bar encoder changed during target trials")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--parent", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--passes", type=int, default=4)
    cli.add_argument("--arm-seconds", type=int, default=210)
    opt = cli.parse_args()
    if not 1 <= opt.passes <= 10 or not 75 <= opt.arm_seconds <= 600:
        cli.error("Invalid bounded workload")
    root = opt.output.resolve()
    config, parent, provenance = parent_state(opt.parent.resolve())
    source = config["execution_model"]
    if not source.get("trade_close_policy"):
        raise ValueError("Expected the V6 midpoint checkpoint")
    args = argparse.Namespace(**config["arguments"])
    for field in ("teacher","calibration","unique_release","eligibility"):
        setattr(args, field, Path(getattr(args,field)).resolve())
    args.output, args.source_revision, args.resume = root, opt.source_revision, False
    args.relative_modes = output_layout("raw-ratio", "coord-ratio")
    args.loss_weights = v5.LossWeights(**source["loss_weights"])
    args.consistency_weight = source["cross_timeframe"]["weight"]
    args.learning_rate = args.fixed_learning_rate = 3e-5
    args.passes, args.batch_size = opt.passes, 512
    args.profile_sessions, args.component_logging, args.forecast_evidence = 0, False, False
    laptop_preflight(args)
    with v5.lease(root):
        torch.set_num_threads(1)
        torch.set_float32_matmul_precision("highest")
        teacher, teacher_receipt = v5.teacher_for(args)
        frozen = state_hash(teacher.state_dict())
        units, release, _ = load_eligible_release(args.unique_release, args.eligibility, args.locality)
        with closing(units.index):
            if (teacher_receipt != source["teacher"] or release["hash"] != source["data"]["parent_hash"]
                    or units.index.seal["hash"] != source["data"]["eligibility"]):
                raise ValueError("The V6 and target-only runs must use identical certified inputs")
            train, dev, audit = populations(units)
            samples = {key: part.rows.select("path", "sha", "eligible").to_dicts()
                       for key, part in (("train",train),("development",dev),("audit",audit))}
            v5.write_json(root/"cohorts.json", samples)
            binding = dict(version="phase2-v7-targets-only", source=opt.source_revision, initialization=provenance,
                           teacher=teacher_receipt, data=source["data"], sampling=v5.digest(samples),
                           optimizer="fresh AdamW", learning_rate=args.learning_rate, seed=SEED,
                           fixed_bar_inputs="V6", passes=opt.passes, batch_size=args.batch_size)
            comparison = dict(contract=binding, arms={}, complete=False)
            variants = {CONTROL:None, **{f"price-{p}-activity-{a}":(p,a) for p,a in POLICIES}}
            for name, policy in variants.items():
                gc.collect()
                torch.cuda.empty_cache()
                result = run_arm(root,args,name,policy,teacher,parent,binding,opt,train,dev)
                comparison["arms"][name] = result
                v5.write_json(root/"comparison.json", comparison)
                print(name, json.dumps(result["points"][str(opt.passes)]["close"]["all"]), flush=True)
            traversals = [tuple((p["interval_origins"], p["updates"], p["cursor"]) for p in row["passes"])
                          for row in comparison["arms"].values()]
            if any(value != traversals[0] for value in traversals):
                raise ValueError("Target-only arms did not use matched batches")
            verify_frozen(teacher, frozen)
            final = str(opt.passes)
            targets = (name for name, policy in variants.items() if policy is not None)
            winner = min(targets, key=lambda name: comparison["arms"][name]["points"][final]["score"])
            comparison.update(winner=winner, audit={})
            for name in (CONTROL,winner):
                args.output = root/name
                model, optimizer, session, evaluator, _ = configure(args,teacher,parent,variants[name])
                contract = json.loads((args.output/"manifest.json").read_text())["model"]
                saved = v5.load_checkpoint(args.output/"checkpoint_last.pt", contract)
                model.load_state_dict(saved["model"])
                report = evaluate(args,audit,teacher,model,session,evaluator(model,teacher,args))
                v5.write_json(args.output/"evaluation-audit.json", dict(step=saved["step"],scope="audit",**report))
                comparison["audit"][name] = summarize(report)
                del model, optimizer
            args.output = root
            args.batch_size = 8192
            dense = cohort(units, units.rows.filter(pl.col("split")==0).sample(n=24,seed=SEED+7,shuffle=True), 8192)
            v5.write_json(root/"speed-cohort.json", dense.rows.select("path","sha","eligible").to_dicts())
            speed = {CONTROL: [], winner: []}
            for name in (CONTROL,winner,winner,CONTROL):
                gc.collect()
                torch.cuda.empty_cache()
                model, optimizer, session, _, gradient = configure(args,teacher,parent,variants[name])
                state = train_state(model,optimizer,binding)
                torch.cuda.reset_peak_memory_stats()
                speed[name].append(train_pass(args,dense,model,teacher,optimizer,binding,state,session,gradient,
                                              time.monotonic()+120))
                del model, optimizer
            verify_frozen(teacher, frozen)
            comparison.update(complete=True, speed_batch_size=args.batch_size, speed=speed)
            v5.write_json(root/"comparison.json", comparison)


if __name__ == "__main__":
    main()
