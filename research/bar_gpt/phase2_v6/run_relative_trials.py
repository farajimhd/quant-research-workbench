"""Bounded Phase 2 target-transform comparison from a stopped V6 checkpoint."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
import gc
import json
from math import log1p
from pathlib import Path
from statistics import mean
import time

import torch

from ..phase2_v5 import run_train as v5
from ..phase2_v5.model import NAMES
from .data import ConsistencySession
from .eligible_data import load_eligible_release
from .mixed_data import MixedRelease
from .model import BarForecast, ConsistencyGradients
from .relative_targets import RelativeEvaluation, RelativeGradients, TrialEvaluation, center_readout, output_layout
from .run_eligible import LAPTOP_RUNTIME, parent_state


ABS = "absolute"
GRID = (
    ("00-control", ABS, ABS),
    ("01-price-ratio", "raw-ratio", ABS),
    ("02-price-log-ratio", "log-ratio", ABS),
    ("03-price-coordinate-ratio", "coord-ratio", ABS),
    ("04-activity-ratio", ABS, "raw-ratio"),
    ("05-activity-log-ratio", ABS, "log-ratio"),
    ("06-activity-coordinate-ratio", ABS, "coord-ratio"),
)


def summary(report):
    """Balance timeframes and populated price bands rather than dollar totals."""
    frames = {}
    for frame in NAMES:
        key = f"{frame}/h01/trade/"
        groups = {str(i): report[f"{key}price_summary/{i}/mae_bps"] for i in range(8)
                  if report.get(f"{key}price_summary/{i}/count", 0) >= 100}
        frames[frame] = dict(mae=report[key+"comparable_close_mae"],
                             persistence_mae=report[key+"persistence_close_mae"],
                             direction=report[key+"from_last/accuracy_pct"],
                             balanced_direction=report[key+"from_last/balanced_accuracy_pct"],
                             price_bands_bps=groups)
    activity = ("trade_volume", "bid_size", "ask_size", "bid_count", "ask_count")
    ratios = [report[f"trial/activity/{name}/mae"]/max(report[f"trial/activity/{name}/persistence_mae"], 1e-9)
              for name in activity]
    return dict(frames=frames,
                price_score=mean(mean(log1p(value) for value in row["price_bands_bps"].values())
                                 for row in frames.values() if row["price_bands_bps"]),
                activity_score=mean(log1p(value) for value in ratios),
                activity_direction_pct=mean(report[f"trial/activity/{name}/direction_pct"] for name in activity),
                direction_pct=mean(row["balanced_direction"] for row in frames.values()),
                spread_mae=report["trial/spread/mae"],
                negative_activity=sum(report[f"trial/activity/{name}/negative"] for name in (*activity,"trade_count")),
                aligned_disagreement={key:value for key,value in report.items() if key.endswith("/head_disagreement_log_bps")},
                missing_anchor_pct=report.get("relative/missing_anchor_pct", 0.),
                near_zero_anchor_pct=report.get("relative/near_zero_fallback_pct", 0.))


def run_arm(args, units, order, teacher, parent, contract, name, price, activity, shape, options):
    output = options.output/name
    output.mkdir()
    args.output = output
    args.relative_modes = output_layout(price, activity, shape)
    relative = any(mode != ABS for mode in args.relative_modes)
    binding = dict(contract, case=name, target_modes=args.relative_modes)
    forecast = BarForecast(v5.Forecast()).cuda()
    forecast.load_state_dict(parent["model"])
    center_readout(forecast, teacher, args.relative_modes)
    optimizer = torch.optim.AdamW(forecast.parameters(), lr=args.learning_rate, fused=True)
    state = dict(parent, model=forecast.state_dict(), optimizer=optimizer.state_dict(), contract=binding)
    gradient_type = RelativeGradients if relative else ConsistencyGradients
    engine = (RelativeEvaluation if relative else TrialEvaluation)(forecast, teacher, args)
    manifest = dict(name=name, execution_model=binding, model=binding, arguments=vars(args), reporting="local")
    manifest = json.loads(json.dumps(manifest, default=str))
    v5.write_json(output/"manifest.json", manifest)
    reporter = v5.Reporter(output, manifest, mode="disabled", project="disabled", upload_files=False)
    deadline = time.monotonic()+options.arm_seconds
    points = []
    try:
        for target in (0, options.updates//2, options.updates):
            profile = None
            if target:
                reporter.update(stage="training", step=state["step"])
                torch.cuda.reset_peak_memory_stats()
                profile = v5.train_pass(args, order, teacher, forecast, optimizer, binding, saved=state,
                                        session_type=ConsistencySession, gradients_type=gradient_type,
                                        update_limit=parent["step"]+target-state["step"], deadline=deadline)
                state = dict(state, model=forecast.state_dict(), optimizer=optimizer.state_dict(), rng=v5.rng_state(),
                             step=profile["updates"], windows=profile["origins"], cursor=profile["cursor"],
                             pass_origins=profile["pass_origins"], schedule_candidates=profile["schedule_candidates"])
                v5.save_checkpoint(output/"checkpoint_last.pt", state)
                if state["step"] != parent["step"]+target:
                    raise InterruptedError("Arm ended before the matched update boundary")
                reporter.log({"train/loss":profile["last_loss"], "train/origins_per_second":profile["origins_per_second"],
                              "train/origins":profile["origins"]}, state["step"])
            if time.monotonic() >= deadline:
                raise TimeoutError("Arm deadline reached before development evaluation")
            reporter.update(stage="development validation", step=state["step"])
            report = v5.evaluate(units, forecast, teacher, args, args.eval_sessions, evaluation=engine,
                                 session_type=ConsistencySession)
            if report is None or time.monotonic() >= deadline:
                raise InterruptedError("Arm evaluation did not complete within its budget")
            v5.write_json(output/f"development-{target:04d}.json", dict(step=state["step"], **report))
            v5.write_json(output/"development-latest.json", dict(step=state["step"], **report))
            reporter.log(v5.report_metrics(report, "development/"), state["step"])
            point = dict(updates=target, step=state["step"], quality=summary(report), training=profile)
            points.append(point)
            v5.write_json(output/"comparison.json", dict(arm=name, points=points))
            print(json.dumps(dict(arm=name, updates=target, price_score=point["quality"]["price_score"],
                                  activity_score=point["quality"]["activity_score"],
                                  rate=profile["origins_per_second"] if profile else None)), flush=True)
    except BaseException as error:
        reporter.finish("failed", repr(error))
        raise
    reporter.finish("complete")
    return dict(arm=name, price=price, activity=activity, shape=shape, points=points)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--parent", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--updates", type=int, default=1200)
    cli.add_argument("--arm-seconds", type=int, default=480)
    cli.add_argument("--shape", action="store_true")
    opt = cli.parse_args()
    if not 20 <= opt.updates <= 10000 or not 60 <= opt.arm_seconds <= 3300:
        cli.error("Invalid bounded arm workload")
    opt.output = opt.output.resolve()
    config, parent, origin = parent_state(opt.parent.resolve())
    before = config["execution_model"]
    args = argparse.Namespace(**config["arguments"])
    for key in ("teacher", "calibration", "unique_release", "eligibility"):
        setattr(args, key, Path(getattr(args,key)).resolve())
    args.output, args.source_revision, args.resume = opt.output, opt.source_revision, None
    args.profile_sessions, args.forecast_evidence = 0, False
    args.loss_weights = v5.LossWeights(**before["loss_weights"])
    args.consistency_weight = before["cross_timeframe"]["weight"]
    v5.preflight(args, runtime_root=LAPTOP_RUNTIME, host="ROG835", ram_reserve_gib=24, disk_reserve_gib=40,
                 desktop_names=("lockapp.exe", "nvidia overlay.exe", "chrome.exe", "notepad.exe", "xboxidp.exe"),
                 desktop_paths=(r"c:\windows\system32\applicationframehost.exe",
                                r"c:\windows\immersivecontrolpanel\systemsettings.exe",
                                str(Path(os.environ["LOCALAPPDATA"])/"Programs/Microsoft VS Code/Code.exe").lower()))
    with v5.lease(opt.output):
        if torch.cuda.mem_get_info()[0] < 16 * 2**30:
            raise RuntimeError("Expected at least 16 GiB of available GPU memory")
        torch.set_num_threads(1)
        torch.set_float32_matmul_precision("highest")
        teacher, frozen = v5.teacher_for(args)
        units, release, _ = load_eligible_release(args.unique_release,args.eligibility,args.locality)
        with closing(units.index):
            if (frozen != before["teacher"] or release["hash"] != before["data"]["parent_hash"]
                    or units.index.seal["hash"] != before["data"]["eligibility"]):
                raise ValueError("Parent teacher, release or eligibility identity differs")
            order = MixedRelease(units,args.mixed_sessions,args.batch_size).order_for_pass(parent["pass_index"])
            if v5.candidate_prefix(order,*parent["cursor"]) != parent["schedule_candidates"]:
                raise ValueError("Parent traversal no longer matches")
            contract = dict(before, version="phase2-v6-relative-trials-v1", source=opt.source_revision,
                            warm_start=origin, optimizer_start="fresh AdamW for all arms",
                            update_limit=opt.updates, development_policy="certified held-out development")
            rows = []
            def train(name, price, activity, shape=ABS):
                if (opt.output/"STOP").exists():
                    raise InterruptedError("Campaign STOP")
                torch.cuda.empty_cache()
                row = run_arm(args, units, order, teacher, parent, contract, name, price, activity, shape, opt)
                if rows:
                    traversal = lambda part: [(point["training"]["interval_origins"], point["training"]["cursor"])
                                              for point in part["points"] if point["training"]]
                    if traversal(row) != traversal(rows[0]):
                        raise ValueError("Arms traversed different examples")
                rows.append(row)
                gc.collect()
                v5.write_json(opt.output/"comparison.json", dict(parent=origin, runs=rows, complete=False))
                return row
            for entry in GRID:
                train(*entry)
            final = lambda arm: arm["points"][-1]["quality"]
            best_price = min(rows[1:4], key=lambda arm:final(arm)["price_score"])
            best_activity = min(rows[4:7], key=lambda arm:final(arm)["activity_score"])
            joined = train("07-combined", best_price["price"], best_activity["activity"])
            if opt.shape:
                level = min((best_price, joined), key=lambda arm:final(arm)["price_score"])
                train("08-shape-difference", level["price"], level["activity"], "log-ratio")
                train("09-shape-coordinate-ratio", level["price"], level["activity"], "coord-ratio")
            v5.write_json(opt.output/"comparison.json", dict(
                parent=origin, runs=rows, complete=True, best_price_arm=best_price["arm"],
                best_activity_arm=best_activity["arm"], combined_arm=joined["arm"]))


if __name__ == "__main__":
    main()
