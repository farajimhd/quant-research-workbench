"""Warm-start V6 on the sealed eligible population and report locally."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
from functools import partial
import gc
import json
import math
from pathlib import Path
import random
from shutil import copyfile
from statistics import median, pstdev

import numpy as np
import torch

from ..phase2_v5 import run_train as v5
from ..v5.checkpoint_transition_v1 import state_hash
from .eligible_data import load_eligible_release
from .model import (BarForecast, CachedEvaluation, CachedGradients, ConsistencyEvaluation,
                    ConsistencyGradients)
from .data import BarSession, ConsistencySession
from .close_trials import CloseTrialEvaluation, CloseTrialGradients, QuoteForecast, QuoteSession
from .mixed_data import MixedRelease
from .run_train import LAPTOP_RUNTIME, read
from .bar_encoder_handoff import apply_encoder, best_encoder
from .batch_profile import profile as profile_encoder_batches
from .relative_targets import RelativeEvaluation, RelativeGradients, center_readout, output_layout


PASSES = 20
PEAK = 1e-5
FLOOR = 1e-6
VERSION = "phase2-v6-eligible-local20"
CLOSE_POLICY = dict(version="first-1s-trade-close-midpoint-v1", reference="completed-uncrossed-midpoint",
                    fallback="last-trade-close", quote_features="gap-spread-valid", isolate_geometry=True)


def laptop_preflight(args):
    runtime = (Path("D:/TradingML/runtimes")
               if getattr(args,"bar_encoder_run",None) or getattr(args,"extension_parent",None) else LAPTOP_RUNTIME)
    v5.preflight(args, runtime_root=runtime, host="ROG835", ram_reserve_gib=24, disk_reserve_gib=40,
                 desktop_names=("lockapp.exe", "nvidia overlay.exe", "rtkuwp_rs5.exe", "chrome.exe",
                                "notepad.exe", "xboxidp.exe"),
                 desktop_paths=(r"c:\windows\system32\applicationframehost.exe",
                                r"c:\windows\immersivecontrolpanel\systemsettings.exe",
                                # WDDM lists these verified laptop desktop apps as compute-capable.
                                r"c:\program files\windowsapps\b9eced6f.armourycrate_6.7.6.0_x64__qmba6cd70vzyy\armourycrate.exe",
                                r"c:\ntws\ntws.exe",
                                str(Path(os.environ["LOCALAPPDATA"])/"Programs/Microsoft VS Code/Code.exe").lower()))


def parent_state(root):
    if not (root/"STOP").is_file() or read(root/"progress.json")["state"] != "stopped":
        raise ValueError("Expected the verified, stopped V6 parent")
    checkpoint = root/"checkpoint_last.pt"
    config = read(root/"manifest.json")
    model = config["execution_model"]
    if model["version"] not in ("phase2-v6-bar-cache-full20", VERSION):
        raise ValueError("Expected the existing V6 forecast architecture and loss")
    state = v5.load_checkpoint(checkpoint, model)
    origin = dict(path=str(checkpoint), sha256=v5.file_hash(checkpoint), step=state["step"])
    return config, state, origin


def promote_midpoint_trial(root):
    """Check the completed comparison and bind the winning full-state checkpoint."""
    comparison = read(root / "comparison.json")
    expected_arms = {"close-control", "separate-close", "midpoint", "midpoint-separate"}
    arms = comparison["arms"]
    if not comparison["complete"] or set(arms) != expected_arms:
        raise ValueError("Midpoint promotion requires four completed matched arms")
    name = min(arms, key=lambda key: arms[key]["quality"]["1s/h01/all"]["model_mae"])
    if name != "midpoint-separate":
        raise ValueError("The combined midpoint arm must have the lowest learned MAE")
    arm = root / name
    manifest = read(arm / "manifest.json")
    trial = manifest["execution_model"]
    if (read(arm / "progress.json")["state"] != "complete" or trial["arm"] != name
            or trial["version"] != "phase2-v6-close-trial-v1"
            or not trial["midpoint_h01"] or not trial["separate_trade_close"]):
        raise ValueError("Unexpected combined trial provenance")
    original_path = Path(comparison["parent"]["path"])
    config, original, provenance = parent_state(original_path.parent)
    old = config["execution_model"]
    exact = ("data", "teacher", "schedule", "optimizer_batches", "loss_weights", "relative_targets", "cross_timeframe")
    if (not isinstance(old.get("relative_targets"), dict) or trial["warm_start"] != provenance
            or comparison["parent"] != provenance or any(trial[key] != old[key] for key in exact)):
        raise ValueError("The arm is not a continuation of the stopped full run")
    checkpoint = arm / "checkpoint_last.pt"
    saved = v5.load_checkpoint(checkpoint, trial)
    completed = arms[name]["training"]
    if (saved["step"] != original["step"] + trial["matched_updates"]
            or saved["step"] != completed["updates"] or saved["pass_index"] != original["pass_index"]
            or list(saved["cursor"]) != completed["cursor"]
            or saved["schedule_candidates"] != completed["schedule_candidates"]
            or saved["windows"] != original["windows"] + completed["interval_origins"]):
        raise ValueError("Promoted checkpoint does not match the trial traversal")
    origin = dict(path=str(checkpoint), sha256=v5.file_hash(checkpoint), step=saved["step"],
                  previous_full_run=provenance, comparison_path=str(root / "comparison.json"),
                  comparison_sha256=v5.file_hash(root / "comparison.json"))
    return config, saved, origin, original_path.parent


def subset(units):
    rows = units.rows.filter(units.rows["split"] == 0)
    return units.with_rows(rows.sample(n=min(128, len(rows)), seed=20261127, shuffle=True))


def train_state(model, optimizer, contract):
    return dict(model=model.state_dict(), optimizer=optimizer.state_dict(), rng=v5.rng_state(),
                contract=contract, step=0, cursor=(0, 0), windows=0, best=float("inf"),
                pass_index=0, pass_origins=0, schedule_candidates=0)


def benchmark(args, units, teacher, model, optimizer, saved, sample, choices, *, training=None,
              session_type=BarSession, gradients_type=CachedGradients, evaluation_type=CachedEvaluation):
    active = (training if training is not None else units).order_for_pass(0)
    rows = []
    baseline = None
    for workers, lanes in choices:
        args.workers, args.session_lanes = workers, lanes
        torch.cuda.reset_peak_memory_stats()
        result = v5.train_pass(args, active, teacher, model, optimizer, saved["contract"], saved=saved,
                               session_type=session_type, gradients_type=gradients_type, training_sample=sample)
        state = state_hash(dict(model=model.state_dict(), optimizer=optimizer.state_dict()))
        engine = evaluation_type(model, teacher, args)
        report = v5.evaluate(units, model, teacher, args, args.eval_sessions,
                             evaluation=engine, session_type=session_type)
        if report is None:
            raise InterruptedError("Benchmark evaluation stopped")
        comparable = {k:v for k,v in report.items() if k not in ("seconds", "origins_per_second")}
        signature = (state, result["updates"], result["interval_origins"])
        if baseline is None:
            baseline = (signature, comparable)
        parity = signature == baseline[0] and all(math.isclose(value, baseline[1][key], rel_tol=1e-10, abs_tol=1e-10)
                                                   for key, value in comparable.items())
        row = dict(workers=workers, lanes=lanes, state_sha256=state, parity=parity, train=result,
                   evaluation={key:report[key] for key in ("loss", "seconds", "origins_per_second", "origins")})
        rows.append(row)
        print(json.dumps(row), flush=True)
        v5.write_json(args.output/"profile.json", dict(runs=rows))
        del engine
        gc.collect()
        torch.cuda.empty_cache()
    rates = {}
    for row in rows:
        if row["parity"]:
            rates.setdefault((row["workers"],row["lanes"]), []).append(row["train"]["origins_per_second"])
    eligible = {key:median(values) for key, values in rates.items()}
    selected = max(eligible, key=eligible.get)
    v5.write_json(args.output/"profile.json", dict(runs=rows, selected=dict(workers=selected[0], lanes=selected[1],
                                                                            origins_per_second=eligible[selected])))


def mixed_benchmark(args, units, teacher, model, optimizer, saved, sample, choices):
    """Compare optimizers on the same source prefix, one controlled change at a time."""
    physical_sessions = args.profile_sessions
    args.profile_loss_samples = True
    held_out = ("loss", "1s/h01/trade/comparable_close_mae", "1s/h10/trade/comparable_close_mae",
                "1s/h01/trade/from_last/accuracy_pct", "1h/h01/trade/comparable_close_mae",
                "daily/h01/trade/comparable_close_mae")
    rows = []
    for mix, workers, lanes in choices:
        if physical_sessions % (mix*units.locality):
            raise ValueError("Profile prefix must end on a complete locality block")
        args.workers, args.session_lanes = workers, lanes
        args.profile_sessions = physical_sessions//mix
        population = MixedRelease(units,mix,args.batch_size) if mix>1 else units
        active = population.order_for_pass(0)
        torch.cuda.reset_peak_memory_stats()
        result = v5.train_pass(args, active, teacher, model, optimizer, saved["contract"], saved=saved,
                               session_type=BarSession, gradients_type=CachedGradients, training_sample=sample)
        engine = CachedEvaluation(model, teacher, args)
        report = v5.evaluate(units, model, teacher, args, args.eval_sessions,
                             evaluation=engine, session_type=BarSession)
        if report is None:
            raise InterruptedError("Benchmark evaluation stopped")
        samples = result.pop("loss_samples")
        row = dict(mix=mix, workers=workers, lanes=lanes, batch_loss_sd=pstdev(samples),
                   optimizer_sha256=state_hash(optimizer.state_dict()), train=result,
                   evaluation={key:report[key] for key in held_out if key in report})
        if rows and (result["updates"],result["interval_origins"]) != (
                rows[0]["train"]["updates"],rows[0]["train"]["interval_origins"]):
            raise ValueError("Mixed benchmark coverage or optimizer update count differs")
        rows.append(row)
        print(json.dumps(row), flush=True)
        v5.write_json(args.output/"mixed-profile.json", dict(runs=rows))
        del engine
        gc.collect()
        torch.cuda.empty_cache()
    baseline = [row for row in rows if row["mix"]==1]
    if len(baseline)!=2 or baseline[0]["optimizer_sha256"]!=baseline[1]["optimizer_sha256"]:
        raise ValueError("The repeated single-session controls did not reproduce")
    v5.write_json(args.output/"mixed-profile.json", dict(runs=rows, complete=True))


def profile_consistency(args, training, units, teacher, model, optimizer, saved):
    """Replay the same committed cursor and optimizer in all profile arms."""
    active = training.order_for_pass(saved["pass_index"])
    weight = args.consistency_weight
    rows = []
    args.forecast_evidence = False
    for candidate in (False, True, False):
        args.consistency_weight = weight if candidate else 0
        torch.cuda.reset_peak_memory_stats()
        result = v5.train_pass(
            args, active, teacher, model, optimizer, saved["contract"], saved=saved,
            session_type=ConsistencySession if candidate else BarSession,
            gradients_type=ConsistencyGradients if candidate else CachedGradients)
        signature = state_hash(dict(model=model.state_dict(), optimizer=optimizer.state_dict()))
        args.consistency_weight = weight
        engine = ConsistencyEvaluation(model, teacher, args)
        report = v5.evaluate(units, model, teacher, args, args.eval_sessions,
                             evaluation=engine, session_type=ConsistencySession)
        if report is None:
            raise InterruptedError("Consistency profile evaluation stopped")
        row = dict(candidate=candidate, state_sha256=signature, training=result, evaluation=report)
        rows.append(row)
        v5.write_json(args.output/"consistency-profile.json", dict(runs=rows, complete=False))
        del engine
        gc.collect()
        torch.cuda.empty_cache()
    if (rows[0]["state_sha256"] != rows[-1]["state_sha256"]
            or len({(row["training"]["updates"], row["training"]["interval_origins"]) for row in rows}) != 1):
        raise ValueError("Consistency profile changed traversal or failed baseline reproducibility")
    v5.write_json(args.output/"consistency-profile.json", dict(runs=rows, complete=True))


def initial_reviews(args, units, sample, teacher, model, reporter, step, session_type, evaluation_type):
    engine = evaluation_type(model, teacher, args)
    for scope, data, split, limit, file in (
        ("development", units, 1, args.eval_sessions, "development-latest.json"),
        ("training", sample, 0, 0, "training-sample-latest.json"),
    ):
        reporter.update(stage=f"{scope} baseline evaluation")
        report = v5.evaluate(data, model, teacher, args, limit, reporter, engine, session_type=session_type,
                             split=split, evidence_scope=scope, evidence_step=step)
        if report is None:
            return False
        if scope == "training":
            report["full_split"] = False
            report["sample"] = "fixed evaluation on up to 128 seeded eligible training sessions"
        v5.write_json(args.output/file, dict(step=step, **report))
        reporter.log(v5.report_metrics(report, ("training_sample" if scope=="training" else scope) + "/"), step)
        reporter.update(latest_evaluation={"scope":scope, "step":step, "loss":report["loss"]})
    return True


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--parent", type=Path)
    mode.add_argument("--resume", action="store_true")
    mode.add_argument("--promote-midpoint-trial", type=Path,
                      help="Resume the winning combined trial as a distinct full-data run")
    cli.add_argument("--eligibility", type=Path)
    cli.add_argument("--workers", type=int, default=8)
    cli.add_argument("--session-lanes", type=int, default=2)
    cli.add_argument("--profile-sessions", type=int, default=0)
    cli.add_argument("--compare-loaders", nargs="+", default=["8:2", "4:2", "12:3", "8:4", "8:2"])
    cli.add_argument("--ticker-symbols", type=Path)
    cli.add_argument("--mixed-sessions", type=int, default=1, choices=(1,4,8))
    cli.add_argument("--compare-mixed", nargs="+", metavar="MIX:WORKERS:LANES")
    cli.add_argument("--consistency-weight", type=float, help="Fork a stopped eligible run with aligned OHLC supervision")
    cli.add_argument("--relative-targets", action="store_true",
                     help="Start a fresh 20-pass raw price ratio and activity coordinate ratio run")
    cli.add_argument("--bar-encoder-run", type=Path,
                     help="Fork the stopped midpoint V6 using the best checkpoint of completed Phase 0 V8")
    cli.add_argument("--batch-profile", type=Path,
                     help="Use the qualified batch and loader settings from a matched encoder profile")
    opt = cli.parse_args()
    promote = opt.promote_midpoint_trial is not None
    swap = opt.bar_encoder_run is not None
    if ((opt.resume or promote) and opt.profile_sessions
            or not (opt.resume or promote or swap) and not opt.eligibility
            or not 1 <= opt.workers <= 32 or not 1 <= opt.session_lanes <= 4
            or not 0 <= opt.profile_sessions <= 8192 or opt.compare_mixed and not opt.profile_sessions):
        cli.error("Invalid resume, eligibility or bounded loader settings")
    output = opt.output.resolve()
    fork = opt.consistency_weight is not None
    if swap and (not opt.parent or opt.eligibility or fork or opt.relative_targets
                 or opt.compare_mixed or opt.ticker_symbols or output.exists()):
        cli.error("Encoder swap requires a stopped midpoint parent and a new run directory")
    if opt.batch_profile and (not swap or opt.profile_sessions):
        cli.error("A completed batch profile applies only to a fresh encoder swap")
    if promote and (fork or opt.relative_targets or opt.eligibility or output.exists()):
        cli.error("Midpoint promotion inherits eligibility and requires a new output directory")
    if opt.relative_targets and (opt.resume or fork or opt.compare_mixed):
        cli.error("Relative targets require a stopped parent and a fresh optimizer and cursor")
    if fork and (opt.resume or opt.compare_mixed or not math.isfinite(opt.consistency_weight)
                 or opt.consistency_weight <= 0 or (output/"manifest.json").exists()
                 or (output/"checkpoint_last.pt").exists()):
        cli.error("Consistency requires a positive weight, a stopped parent and a new output directory")
    if opt.resume:
        config = read(output/"manifest.json")
        origin = config["warm_start"]
        parent = None
    elif promote:
        config, parent, origin, records = promote_midpoint_trial(opt.promote_midpoint_trial.resolve())
    else:
        config, parent, origin = parent_state(opt.parent.resolve())
    previous = config["execution_model"]
    relative_policy = previous.get("relative_targets") if opt.resume or promote or swap else None
    close_policy = CLOSE_POLICY if promote else previous.get("trade_close_policy")
    if close_policy and (close_policy != CLOSE_POLICY or not relative_policy):
        cli.error("Unsupported trade-close policy")
    if opt.relative_targets:
        if "cross_timeframe" not in previous or not previous.get("optimizer_batches"):
            cli.error("Relative targets require a cross-timeframe V6 parent with mixed sessions")
        relative_policy = dict(version="last-completed-by-timeframe-v1", price="raw-ratio",
                               activity="coord-ratio", shape="absolute")
    if not (opt.resume or promote or swap) and previous.get("relative_targets"):
        cli.error("Resume a relative-target checkpoint with --resume")
    if swap and (not relative_policy or close_policy != CLOSE_POLICY
                 or not previous.get("cross_timeframe") or not previous.get("optimizer_batches")):
        cli.error("Encoder swap inherits the latest midpoint, consistency, and mixed-session contract")
    args = argparse.Namespace(**config["arguments"])
    args.bar_encoder_run = (opt.bar_encoder_run.resolve() if swap else
                            Path(args.bar_encoder_run) if opt.resume and getattr(args,"bar_encoder_run",None) else None)
    for key in ("teacher", "calibration", "unique_release"):
        setattr(args,key,Path(getattr(args,key)).resolve())
    args.eligibility = Path(args.eligibility if opt.resume or promote or swap else opt.eligibility).resolve()
    args.loss_weights = v5.LossWeights(**previous["loss_weights"])
    consistency_policy = previous.get("cross_timeframe") if opt.resume or relative_policy else None
    if fork:
        consistency_policy = dict(version="aligned-trade-ohlc-v1", weight=opt.consistency_weight)
    args.consistency_weight = consistency_policy["weight"] if consistency_policy else 0.
    args.source_revision, args.output = opt.source_revision, output
    args.resume = output/"checkpoint_last.pt" if opt.resume else None
    args.passes, args.learning_rate, args.pass_cosine_floor = PASSES, PEAK, FLOOR
    if relative_policy:
        if not consistency_policy or not args.loss_weights.uses_anchor:
            cli.error("Relative targets require the prior anchor and consistency objectives")
        args.relative_modes = output_layout(relative_policy["price"], relative_policy["activity"], relative_policy["shape"])
        if not swap:
            args.learning_rate = previous["schedule"]["start"] if opt.resume or promote else 1e-6
            args.pass_cosine_floor = previous["schedule"]["end"] if opt.resume or promote else 1e-5
    args.midpoint_h01 = args.separate_trade_close = bool(close_policy)
    args.component_logging, args.fine_move_diagnostics, args.forecast_evidence = True, 2, True
    args.profile_sessions = opt.profile_sessions
    if not (opt.resume or fork or promote or swap):
        args.workers, args.session_lanes = opt.workers, opt.session_lanes
        if not relative_policy:
            args.mixed_sessions = opt.mixed_sessions
    mix = getattr(args,"mixed_sessions",1)
    encoder, encoder_proof = (best_encoder(args.bar_encoder_run,previous["teacher"],origin)
                              if args.bar_encoder_run else (None,None))
    if opt.resume and encoder_proof != previous.get("bar_encoder_handoff"):
        raise ValueError("Resume requires exactly the original frozen Phase 0 V8 checkpoint")
    qualification = None
    if swap:
        args.validation_batch_size = args.batch_size
    if opt.batch_profile:
        path = opt.batch_profile.resolve()
        qualification = read(path)
        if (not qualification["complete"] or qualification["source"] != opt.source_revision
                or qualification["parent"] != origin or qualification["encoder"] != encoder_proof
                or qualification["data"] != previous["data"]["hash"]
                or qualification["validation_batch_size"] != args.validation_batch_size):
            raise ValueError("Batch profile provenance does not match the forecast run")
        selected = qualification["selected"]
        args.batch_size, args.workers, args.session_lanes = selected["batch_size"],selected["workers"],selected["lanes"]
        qualification = dict(path=str(path),sha256=v5.file_hash(path),selected=selected)
    laptop_preflight(args)
    with v5.lease(output):
        if torch.cuda.mem_get_info()[0] < 16 * 2**30:
            raise RuntimeError("Expected at least 16 GiB of available GPU memory")
        torch.set_num_threads(1)
        torch.set_float32_matmul_precision("highest")
        random.seed(51771)
        np.random.seed(51771)
        torch.manual_seed(51771)
        teacher, frozen = v5.teacher_for(args)
        units, release, coverage = load_eligible_release(args.unique_release, args.eligibility, args.locality)
        with closing(units.index):
            base_hash = previous["data"].get("parent_hash", previous["data"]["hash"])
            if frozen != previous["teacher"] or release["hash"] != base_hash:
                raise ValueError("Warm-start teacher or source shards differ")
            if encoder is not None:
                apply_encoder(teacher,encoder)
            args.pass_origins_total = units.train_eligible
            merged_hash = v5.digest(dict(parent=base_hash, eligibility=units.index.seal["hash"]))
            data = dict(release, hash=merged_hash, parent_hash=base_hash, eligibility=units.index.seal["hash"],
                        split_counts=coverage)
            schedule = dict(kind="cosine_once_per_completed_pass", passes=PASSES,
                            start=args.learning_rate, end=args.pass_cosine_floor,
                            candidates_per_pass=args.pass_origins_total)
            contract = dict(previous, version=VERSION, source=previous["source"] if opt.resume else opt.source_revision,
                            data=data, schedule=schedule, warm_start=origin)
            if encoder_proof:
                contract["bar_encoder_handoff"] = encoder_proof
            if consistency_policy:
                contract["cross_timeframe"] = consistency_policy
            if relative_policy:
                contract["relative_targets"] = relative_policy
                if data["hash"] != previous["data"]["hash"]:
                    raise ValueError("Relative targets must reuse the parent's certified eligible data")
            if close_policy:
                contract["trade_close_policy"] = close_policy
            if mix>1:
                contract["optimizer_batches"] = dict(policy="mixed-sessions-v1", sessions=mix, locality=args.locality)
                if encoder_proof:
                    contract["optimizer_batches"].update(batch_size=args.batch_size,
                                                          validation_batch_size=args.validation_batch_size)
            if qualification:
                contract["batch_profile"] = qualification
            training = MixedRelease(units,mix,args.batch_size) if mix>1 else units
            model = (QuoteForecast if close_policy else BarForecast)(v5.Forecast()).cuda()
            optimizer = torch.optim.AdamW(model.parameters(), lr=args.learning_rate, fused=True)
            checkpoint = output/"checkpoint_last.pt"
            if opt.resume or fork or promote:
                if fork or promote:
                    if any(v5.digest(contract[key]) != v5.digest(previous[key])
                           for key in ("data", "schedule", "optimizer_batches", "loss_weights")):
                        raise ValueError("Consistency fork changed the parent traversal or base objective")
                    saved = dict(parent, contract=contract, best=float("inf"))
                    # Initial reviews run before train_pass restores the full
                    # optimizer and cursor, so load the forecast weights now.
                    model.load_state_dict(saved["model"])
                else:
                    saved = v5.load_checkpoint(checkpoint, contract)
                if saved["pass_index"] >= PASSES:
                    raise ValueError("The run has completed all requested passes")
                active = training.order_for_pass(saved["pass_index"])
                if v5.candidate_prefix(active,*saved["cursor"]) != saved["schedule_candidates"]:
                    raise ValueError("Resume cursor differs from the eligible population")
            else:
                model.load_state_dict(parent["model"])
                if relative_policy and not swap:
                    center_readout(model, teacher, args.relative_modes)
                saved = train_state(model, optimizer, contract)
                if args.profile_sessions:
                    # state_dict tensors alias parameters until copied off device.
                    saved["model"] = {key:value.detach().cpu().clone() for key,value in saved["model"].items()}
                else:
                    v5.save_checkpoint(checkpoint,saved)
            if fork or opt.relative_targets or promote or swap:
                # Preserve the completed census of the same eligible population.
                for name in ("training-target-distribution-v2.json", "ticker-symbols.json"):
                    path = (records if promote else opt.parent.resolve())/name
                    if path.is_file():
                        copyfile(path, output/name)
            sample = subset(units)
            session_type = ConsistencySession if consistency_policy else BarSession
            gradients_type = RelativeGradients if relative_policy else ConsistencyGradients if consistency_policy else CachedGradients
            evaluation_type = RelativeEvaluation if relative_policy else ConsistencyEvaluation if consistency_policy else CachedEvaluation
            if close_policy:
                session_type = partial(QuoteSession, midpoint=True)
                gradients_type, evaluation_type = CloseTrialGradients, CloseTrialEvaluation
            if args.profile_sessions:
                if swap:
                    batch,workers,lanes = args.batch_size,args.workers,args.session_lanes
                    variants = ((batch//2,workers,lanes),(batch*2,workers,lanes),(batch,12,lanes))
                    profile_encoder_batches(args,units,teacher,model,optimizer,saved,variants,
                                            session_type=session_type,gradients_type=gradients_type,
                                            evaluation_type=evaluation_type)
                    return
                if fork:
                    profile_consistency(args, training, units, teacher, model, optimizer, saved)
                    return
                if opt.compare_mixed:
                    choices = [tuple(map(int, choice.split(":"))) for choice in opt.compare_mixed]
                    if any(m not in (1,4,8) or not 1<=w<=32 or not 1<=l<=4 for m,w,l in choices):
                        raise ValueError("Invalid mixed benchmark configuration")
                    mixed_benchmark(args,units,teacher,model,optimizer,saved,sample,choices)
                    return
                choices = [tuple(map(int, choice.split(":"))) for choice in opt.compare_loaders]
                if any(not 1 <= w <= 32 or not 1 <= l <= 4 for w,l in choices):
                    raise ValueError("Invalid benchmark workers or lanes")
                benchmark(args, units, teacher, model, optimizer, saved, sample, choices,
                          training=training if relative_policy else None, session_type=session_type,
                          gradients_type=gradients_type, evaluation_type=evaluation_type)
                return
            if fork or promote:
                v5.save_checkpoint(checkpoint, saved)
            if opt.ticker_symbols:
                from ..phase2_v5.evidence import read_symbols
                v5.write_json(output/"ticker-symbols.json", read_symbols(opt.ticker_symbols))
            report_config = dict(model=contract, execution_model=contract, execution_source=args.source_revision,
                                 arguments=vars(args), warm_start=origin, reporting="local", wandb_upload_files=False,
                                 execution_host="ROG835", panel_title=("Phase 2 V6 · frozen Phase 0 V8 encoder" if encoder_proof else
                                     "Phase 2 V6 · midpoint and separate close" if close_policy else
                                     "Phase 2 V6 · anchored ratios" if relative_policy else "Phase 2 V6 · cross-timeframe"
                                     if consistency_policy else "Phase 2 V6 · eligible origins"),
                                 training_sample_hash=v5.digest(sample.rows["path"].to_list()))
            v5.write_json(output/"manifest.json", json.loads(json.dumps(report_config, default=str)))
            reporter = v5.Reporter(output, report_config, mode="disabled", project="disabled", upload_files=False)
            try:
                reporter.update(epoch=saved["pass_index"]+1, epochs=PASSES, step=saved["step"], done=saved["windows"],
                                learning_rate=v5.cosine_by_pass(args.learning_rate,args.pass_cosine_floor,saved["pass_index"],PASSES),
                                pass_origins_done=saved["schedule_candidates"], pass_origins_total=args.pass_origins_total)
                status = "stopped"
                if opt.resume and saved["step"] or initial_reviews(
                        args, units, sample, teacher, model, reporter, saved["step"], session_type, evaluation_type):
                    status = v5.train(args, training, teacher, model, optimizer, contract, reporter, saved,
                                      session_type=session_type, gradients_type=gradients_type,
                                      evaluation_type=evaluation_type, training_sample=sample)
            except BaseException as error:
                reporter.finish("failed", repr(error))
                raise
            reporter.finish(status)


if __name__ == "__main__":
    main()
