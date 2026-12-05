"""Profile and continue the full V6 traversal with causal forming-candle heads."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
import gc
import json
from pathlib import Path
import re
from shutil import copyfile

import psutil
import torch

from ..phase2_v5 import run_train as shared
from ..phase2_v6.bar_encoder_handoff import apply_encoder
from ..phase2_v6.eligible_data import load_eligible_release
from ..phase2_v6.mixed_data import MixedRelease
from ..phase2_v6.relative_targets import output_layout
from ..phase2_v6.run_eligible import initial_reviews, laptop_preflight, subset
from ..phase2_v6.run_train import read
from ..phase2_v6.close_trials import QuoteForecast
from ..v5.checkpoint_transition_v1 import state_hash
from .data import FormingSession
from .model import FormingEvaluation, FormingForecast, FormingGradients
from . import batch_trials


VERSION = "phase2-v8-forming-latest-1s-v1"
ENGINE = dict(session_type=FormingSession, gradients_type=FormingGradients, evaluation_type=FormingEvaluation)


def transfer_state(model, optimizer, parent, contract):
    """Keep old Adam slots by parameter name, with fresh slots for new layers."""
    model.load_parent(parent["model"])
    reference = QuoteForecast(shared.Forecast())
    old = parent["optimizer"]
    new = optimizer.state_dict()
    if len(old["param_groups"]) != 1 or len(new["param_groups"]) != 1:
        raise ValueError("Optimizer transfer requires the original single AdamW group")
    old_group, new_group = old["param_groups"][0], new["param_groups"][0]
    old_ids = dict(zip(dict(reference.named_parameters()), old_group["params"], strict=True))
    new_ids = dict(zip(dict(model.named_parameters()), new_group["params"], strict=True))
    optimizer_data = dict(
        state={new_ids[name]: old["state"][old_id] for name, old_id in old_ids.items() if old_id in old["state"]},
        param_groups=[dict(old_group, params=new_group["params"])])
    return dict(parent, model={name: tensor.detach().cpu().clone() for name, tensor in model.state_dict().items()},
                optimizer=optimizer_data, contract=contract, best=float("inf"))


def parent_checkpoint(root, contract, *, recover_nonfinite=False):
    progress = read(root/"progress.json")
    failed = None
    if recover_nonfinite:
        if progress["state"] == "failed":
            failed = re.fullmatch(r"FloatingPointError\('Invalid update (\d+) at (\d+)/(\d+)'\)", progress.get("error", ""))
        if not failed:
            raise ValueError("Recovery requires a recorded nonfinite optimizer update")
        owner = read(root/"process.json")
        try:
            process = psutil.Process(owner["pid"])
            if abs(process.create_time() - owner["created"]) < .01:
                raise ValueError("The failed run's trainer still owns its checkpoint")
        except psutil.NoSuchProcess:
            pass
    elif not (root/"STOP").is_file() or progress["state"] != "stopped":
        raise ValueError("Expected the gracefully stopped V6 source run")
    checkpoint = root/"checkpoint_last.pt"
    state = shared.load_checkpoint(checkpoint, contract)
    if failed and tuple(map(int, failed.groups())) != (state["step"], *state["cursor"]):
        raise ValueError("Recovery checkpoint does not identify the exact failed update")
    return state, dict(path=str(checkpoint), sha256=shared.file_hash(checkpoint), step=state["step"],
                       pass_index=state["pass_index"], cursor=list(state["cursor"]))


def pinned_encoder(teacher, proof, teacher_proof):
    path = Path(proof["path"])
    receipt = read(path.with_suffix(".proof.json"))
    if receipt["sha256"] != proof["sha256"] or receipt["step"] != proof["step"]:
        raise ValueError("Frozen encoder proof differs from the V6 run")
    contract = torch.load(path, map_location="cpu", weights_only=False)["contract"]
    state = shared.load_checkpoint(path, contract)
    if contract["teacher"] != teacher_proof or state["cursor"][0] != proof["pass_index"]:
        raise ValueError("Frozen encoder checkpoint does not match the V6 run")
    apply_encoder(teacher, state["model"])


def matching_prefix(args, units, saved):
    active = MixedRelease(units, args.mixed_sessions, args.batch_size).order_for_pass(saved["pass_index"])
    if shared.candidate_prefix(active, *saved["cursor"]) != saved["schedule_candidates"]:
        raise ValueError("Continuation differs from the saved V6 traversal")
    return active


def run_profile(args, units, teacher, model, optimizer, saved, options):
    """Compare unchanged optimizer updates and exact cursor on practical loaders."""
    active = matching_prefix(args, units, saved)
    rows = []
    args.forecast_evidence = False
    for workers, lanes in options:
        args.workers, args.session_lanes = workers, lanes
        torch.cuda.reset_peak_memory_stats()
        try:
            train = shared.train_pass(args, active, teacher, model, optimizer, saved["contract"], saved=saved,
                                      session_type=FormingSession, gradients_type=FormingGradients,
                                      update_limit=args.profile_updates)
            engine = FormingEvaluation(model, teacher, args)
            evaluation = shared.evaluate(units, model, teacher, args, args.profile_eval_sessions,
                                         evaluation=engine, session_type=FormingSession)
            del engine
            signature = state_hash(dict(model=model.state_dict(), optimizer=optimizer.state_dict()))
            if train["updates"] != saved["step"] + args.profile_updates or evaluation is None:
                raise RuntimeError("Incomplete profile workload")
            comparable = {key: evaluation[key] for key in
                          ("loss", "origins", "origins_per_second", "seconds", "forming_loss", "cross_timeframe_loss")}
            row = dict(workers=workers, lanes=lanes, training=train, evaluation=comparable, state_sha256=signature,
                       peak_reserved_bytes=torch.cuda.max_memory_reserved())
            previous = next((item for item in rows if "training" in item), None)
            if previous is not None and (
                previous["training"]["cursor"] != train["cursor"] or
                previous["training"]["interval_origins"] != train["interval_origins"] or
                previous["state_sha256"] != signature
            ):
                raise ValueError("Matched loader must preserve traversal and full optimizer parity")
        except torch.OutOfMemoryError as error:
            row = dict(workers=workers, lanes=lanes, error=str(error).splitlines()[0])
        rows.append(row)
        print(json.dumps(row), flush=True)
        gc.collect()
        torch.cuda.empty_cache()
    passing = [row for row in rows if "training" in row]
    if not passing:
        raise RuntimeError("No loader profile completed")
    winner = max(passing, key=lambda row: row["training"]["origins_per_second"])
    shared.write_json(args.output/"forming-profile.json", dict(
        parent=saved["contract"]["warm_start"], source=args.source_revision, updates=args.profile_updates,
        validation_sessions=args.profile_eval_sessions, rows=rows, selected=winner))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--parent", type=Path)
    mode.add_argument("--recover-nonfinite", type=Path, help="Retry a failed update from its last verified checkpoint")
    mode.add_argument("--resume", action="store_true")
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--profile-updates", type=int, default=0)
    cli.add_argument("--profile-eval-sessions", type=int, default=24)
    cli.add_argument("--profile-loaders", nargs="+", default=("12:3", "12:2", "16:2"))
    cli.add_argument("--profile", type=Path, help="Qualified loader profile from this parent and source")
    cli.add_argument("--batch-trials", nargs="+", type=int, help="Compare effective batch sizes on matched origins")
    cli.add_argument("--batch-trial-groups", type=int, default=80)
    opt = cli.parse_args()
    output = opt.output.resolve()
    origin_run = opt.parent or opt.recover_nonfinite
    parent = origin_run.resolve() if origin_run else None
    config = read((parent or output)/"manifest.json")
    previous = config["execution_model"]
    if opt.resume:
        if previous["version"] != VERSION or opt.source_revision != previous["source"]:
            cli.error("Resume requires the exact Phase 2 V8 contract and source")
        source, origin = None, previous["warm_start"]
    else:
        version_ok = previous["version"] == "phase2-v6-eligible-local20" or (
            previous["version"] == VERSION and
            previous["cross_timeframe"]["version"] == "exact-rollups-and-covered-trade-extrema-v2")
        if not version_ok or not previous.get("bar_encoder_handoff"):
            cli.error("Expected a compatible full V6 or V8 run with the frozen Phase 0 V8 encoder")
        source, origin = parent_checkpoint(parent, previous, recover_nonfinite=bool(opt.recover_nonfinite))
    args = argparse.Namespace(**config["arguments"])
    for name in ("unique_release", "eligibility", "teacher", "calibration", "bar_encoder_run"):
        setattr(args, name, Path(getattr(args, name)))
    args.output, args.source_revision, args.resume = output, opt.source_revision, opt.resume
    args.loss_weights = shared.LossWeights(**previous["loss_weights"])
    args.profile_sessions = 0
    args.profile_updates, args.profile_eval_sessions = opt.profile_updates, opt.profile_eval_sessions
    args.forming_weight = .5
    args.consistency_weight = previous["cross_timeframe"]["weight"]
    args.forecast_evidence = True
    args.component_logging = True
    args.census_latest_1s = True
    args.midpoint_h01 = False
    args.relative_modes = output_layout("raw-ratio", "coord-ratio", "absolute")
    args.pass_origins_total = previous["schedule"]["candidates_per_pass"]
    contract = previous if opt.resume else dict(
        previous, version=VERSION, source=args.source_revision, warm_start=origin,
        relative_targets=dict(version="latest-completed-1s-close-per-stream-v1", price="raw-ratio",
                              activity="coord-ratio", shape="absolute"),
        cross_timeframe=dict(version="exact-rollups-and-covered-trade-extrema-v2",
                             weight=args.consistency_weight, partial_weight=.25),
        forming=dict(timeframes=["10s", "1m", "1h", "daily"], weight=args.forming_weight,
                     alignment="scheduled strict interior; labels require source interval match",
                     schedule="UTC fixed intraday buckets; America/New_York regular 09:30–16:00 daily",
                     split="inherited", lead_buckets=5))
    if not opt.resume:
        contract.pop("trade_close_policy", None)
        contract.pop("batch_profile", None)
    if opt.profile:
        profile = read(opt.profile)
        if profile["parent"] != origin or profile["source"] != args.source_revision:
            raise ValueError("Loader profile provenance differs")
        args.workers, args.session_lanes = (profile["selected"][key] for key in ("workers", "lanes"))
        contract["loader_profile"] = dict(path=str(opt.profile.resolve()), sha256=shared.file_hash(opt.profile))
        if "batch_size" in profile["selected"]:
            args.batch_size = profile["selected"]["batch_size"]
            args.resume_split_cursor = origin["cursor"]
            contract["optimizer_batches"] = dict(previous["optimizer_batches"], batch_size=args.batch_size)
    laptop_preflight(args)
    torch.set_num_threads(1)
    torch.set_float32_matmul_precision("highest")
    with shared.lease(output):
        teacher, frozen = shared.teacher_for(args)
        if frozen != contract["teacher"]:
            raise ValueError("V29 decoder/teacher differs")
        pinned_encoder(teacher, contract["bar_encoder_handoff"], frozen)
        units, release, coverage = load_eligible_release(args.unique_release, args.eligibility, args.locality)
        with closing(units.index):
            data = contract["data"]
            if (release["hash"] != data["parent_hash"] or units.index.seal["hash"] != data["eligibility"]
                    or tuple(coverage) != tuple(data["split_counts"]) or units.train_eligible != args.pass_origins_total):
                raise ValueError("Certified data no longer matches the V6 traversal")
            model = FormingForecast(shared.Forecast()).cuda()
            optimizer = torch.optim.AdamW(model.parameters(), lr=args.learning_rate, fused=True)
            checkpoint = output/"checkpoint_last.pt"
            if opt.resume:
                saved = shared.load_checkpoint(checkpoint, contract)
            elif previous["version"] == VERSION:
                model.load_state_dict(source["model"])
                saved = dict(source, contract=contract, best=float("inf"))
            else:
                saved = transfer_state(model, optimizer, source, contract)
            matching_prefix(args, units, saved)
            if opt.batch_trials:
                if (opt.resume or opt.profile or opt.profile_updates or not 8 <= opt.batch_trial_groups <= 256
                        or any(size < 1024 or size > 32768 or size % 1024 for size in opt.batch_trials)):
                    cli.error("Batch study requires a stopped parent and bounded group and batch counts")
                args.workers, args.session_lanes = 12, 2
                batch_trials.run(args, units, teacher, model, optimizer, saved, opt.batch_trials,
                                 opt.batch_trial_groups)
                return
            if opt.profile_updates:
                if opt.resume or opt.profile or not 1 <= opt.profile_updates <= 1024:
                    cli.error("Profile is a bounded replay from the stopped parent")
                choices = [tuple(map(int, option.split(":"))) for option in opt.profile_loaders]
                run_profile(args, units, teacher, model, optimizer, saved, choices)
                return
            sample = subset(units)
            if not opt.resume:
                inherited = ["ticker-symbols.json"]
                if previous["version"] == VERSION:
                    inherited.append("training-target-distribution-v2.json")
                for name in inherited:
                    if (parent/name).is_file():
                        copyfile(parent/name, output/name)
                shared.save_checkpoint(checkpoint, saved)
            report_config = dict(model=contract, execution_model=contract, execution_source=args.source_revision,
                                 arguments=vars(args), warm_start=origin, reporting="local", wandb_upload_files=False,
                                 execution_host=os.environ["COMPUTERNAME"], panel_title="Phase 2 V8 · forming + future",
                                 training_sample_hash=shared.digest(sample.rows["path"].to_list()))
            shared.write_json(output/"manifest.json", json.loads(json.dumps(report_config, default=str)))
            reporter = shared.Reporter(output, report_config, mode="disabled", project="disabled", upload_files=False)
            try:
                pass_index = saved["pass_index"]
                rate = shared.cosine_by_pass(args.learning_rate, args.pass_cosine_floor, pass_index, args.passes)
                reporter.update(epoch=pass_index+1, epochs=args.passes, step=saved["step"], done=saved["windows"],
                                learning_rate=rate, pass_origins_done=saved["schedule_candidates"],
                                pass_origins_total=args.pass_origins_total)
                status = "stopped"
                if opt.resume or initial_reviews(args, units, sample, teacher, model, reporter, saved["step"],
                                                  FormingSession, FormingEvaluation):
                    status = shared.train(args, MixedRelease(units,args.mixed_sessions,args.batch_size),
                                          teacher, model, optimizer, contract, reporter, saved,
                                          training_sample=sample, **ENGINE)
            except BaseException as error:
                reporter.finish("failed", repr(error))
                raise
            reporter.finish(status)


if __name__ == "__main__":
    main()
