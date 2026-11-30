"""Run matched price-supervision comparisons from a stopped anchored V6 run."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from contextlib import closing
import gc
import json
from functools import partial
from pathlib import Path
import time

import numpy as np
import torch

from ..phase2_v5 import run_train as v5
from ..phase2_v5.model import NAMES
from .data import ConsistencySession
from .close_trials import CloseTrialEvaluation, CloseTrialGradients, QuoteForecast, QuoteSession
from .eligible_data import load_eligible_release
from .mixed_data import MixedRelease
from .model import BarForecast
from .relative_targets import RelativeEvaluation, RelativeGradients, output_layout
from .run_eligible import laptop_preflight, parent_state


def fit_scales(units):
    """Use training-only, nonzero close moves with equal per-session sample caps."""
    train = units.rows.filter(units.rows["split"] == 0)
    sample = units.with_rows(train.sample(n=min(96, len(train)), seed=11953, shuffle=True))
    moves = [[] for _ in NAMES]
    paths = []
    for i, row in sample.iter_load(0, 0):
        _, session = sample.load(i, row)
        paths.append(dict(path=row[0], sha256=row[1]))
        pick = np.linspace(0, len(session.origins) - 1, min(1024, len(session.origins)), dtype=np.int64)
        for frame, (pool, targets) in enumerate(zip(session.pools, session.targets)):
            end, future = session.endpoints[pick, frame], targets[pick, 0]
            label = future.clip(min=0)
            raw, valid = pool["values"][:, 3], pool["valid"][:, 3].astype(bool)
            keep = (future >= 0) & valid[end] & valid[label] & (raw[end] != raw[label])
            moves[frame].append(np.abs(np.log(raw[label[keep]].astype("f8") / raw[end[keep]])))
    values = [np.concatenate(frame) for frame in moves]
    if any(not len(frame) for frame in values):
        raise ValueError("Training scale calibration needs nonzero moves in every timeframe")
    medians = np.array([np.median(frame) for frame in values])
    # Square-root scaling moderates the large horizon differences while
    # retaining at least 5% of the inherited long-horizon price factor.
    scales = np.sqrt(medians[0] / np.maximum(medians, medians[0])).clip(.05, 1.)
    return dict(paths=paths, moves=[len(frame) for frame in values],
                median_log_moves=medians.tolist(), factors=scales.tolist())


def quality(report):
    horizons = ("1s/h01", "1s/h10", "10s/h01", "10s/h06", "1m/h01", "1h/h01", "daily/h01")
    fields = ("comparable_close_mae", "persistence_close_mae", "from_last/down_recall_pct",
              "from_last/up_recall_pct", "from_last_1bp/down_recall_pct", "from_last_1bp/up_recall_pct",
              "from_last_1bp/flat_recall_pct", "from_last_1bp/predicted_flat_pct",
              "from_last_1bp/balanced_accuracy_pct", "from_last_1bp/down_count", "from_last_1bp/up_count")
    rows = {horizon: {field: report.get(f"{horizon}/trade/{field}") for field in fields}
            for horizon in horizons}
    for key, value in report.items():
        if key.startswith("close_trial/"):
            _, scope, field = key.split("/")
            rows.setdefault(f"1s/h01/{scope}", {})[field] = value
    return rows


def evaluate(args, units, teacher, model, *, close_ablation=False):
    # Both arms use the inherited objective for a comparable development curve.
    evaluator = CloseTrialEvaluation if close_ablation else RelativeEvaluation
    engine = evaluator(model, teacher, argparse.Namespace(**{**vars(args), "price_loss_scales": None}))
    session = partial(QuoteSession, midpoint=args.midpoint_h01) if close_ablation else ConsistencySession
    result = v5.evaluate(units, model, teacher, args, 0, evaluation=engine, session_type=session)
    if result is None:
        raise InterruptedError("Development evaluation stopped")
    return result


def forecast_from(parent, midpoint):
    model = (QuoteForecast if midpoint else BarForecast)(v5.Forecast()).cuda()
    stored = parent["model"]
    if not midpoint:
        model.load_state_dict(stored)
        return model, parent["optimizer"]
    # The projection starts at zero. Preserve inherited tensors and AdamW
    # moments exactly, appending one new parameter with empty optimizer state.
    new_key = "quote_projection.weight"
    if list(model.state_dict()) != [*stored, new_key]:
        raise ValueError("Quote projection must append after inherited parameters")
    model.load_state_dict({**stored, new_key: model.quote_projection.weight.detach()})
    groups = parent["optimizer"]["param_groups"]
    if len(groups) != 1 or len(groups[0]["params"]) != len(list(model.parameters())) - 1:
        raise ValueError("Unexpected parent AdamW parameter layout")
    indices = groups[0]["params"]
    adapted = dict(parent["optimizer"], param_groups=[dict(groups[0], params=[*indices, max(indices) + 1])])
    return model, adapted


def run_arm(args, units, order, teacher, parent, shared, name, scales, opt, initial, *, midpoint=False, separate=False):
    args.output = opt.output / name
    args.output.mkdir()
    args.price_loss_scales = scales
    args.midpoint_h01, args.separate_trade_close = midpoint, separate
    contract = dict(shared, arm=name, price_loss_scales=scales,
                    midpoint_h01=midpoint, separate_trade_close=separate)
    model, optimizer_state = forecast_from(parent, midpoint)
    state = dict(parent, contract=contract, model=model.state_dict(), optimizer=optimizer_state)
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.learning_rate, fused=True)
    if initial is None:
        initial = evaluate(args, units, teacher, model, close_ablation=opt.close_ablation)
    config = dict(model=contract, execution_model=contract, execution_source=opt.source_revision,
                  arguments=vars(args), reporting="local")
    v5.write_json(args.output / "manifest.json", json.loads(json.dumps(config, default=str)))
    reporter = v5.Reporter(args.output, config, mode="disabled", project="disabled", upload_files=False)
    try:
        v5.write_json(args.output / "development-initial.json", dict(step=parent["step"], **initial))
        reporter.log(v5.report_metrics(initial, "development/"), parent["step"])
        reporter.update(stage="training", step=parent["step"])
        torch.cuda.reset_peak_memory_stats()
        deadline = time.monotonic() + opt.arm_seconds
        profile = v5.train_pass(args, order, teacher, model, optimizer, contract, saved=state,
                                session_type=partial(QuoteSession, midpoint=True) if midpoint else ConsistencySession,
                                gradients_type=CloseTrialGradients if midpoint else RelativeGradients,
                                update_limit=opt.updates, deadline=deadline - 30)
        step = profile["updates"]
        if step != parent["step"] + opt.updates:
            raise InterruptedError("Trial stopped before the matched update boundary")
        losses = profile.pop("loss_samples", [])
        profile["loss_quantiles"] = dict(zip(("p50", "p90", "p99"), np.quantile(losses, (.5, .9, .99)).tolist()))
        reporter.log({"train/loss": profile["last_loss"], "train/origins_per_second": profile["origins_per_second"]}, step)
        reporter.update(stage="development validation", step=step)
        report = evaluate(args, units, teacher, model, close_ablation=opt.close_ablation)
        if time.monotonic() >= deadline:
            raise TimeoutError("Development evaluation exceeded trial deadline")
        v5.write_json(args.output / "development-latest.json", dict(step=step, **report))
        reporter.log(v5.report_metrics(report, "development/"), step)
        v5.save_checkpoint(args.output / "checkpoint_last.pt", dict(
            state, model=model.state_dict(), optimizer=optimizer.state_dict(), rng=v5.rng_state(),
            step=step, windows=profile["origins"], cursor=profile["cursor"],
            pass_origins=profile["pass_origins"], schedule_candidates=profile["schedule_candidates"]))
    except BaseException as error:
        reporter.finish("failed", repr(error))
        raise
    reporter.finish("complete")
    return dict(training=profile, initial=quality(initial), development_origins=report["origins"], development_loss=report["loss"],
                development_speed=report["origins_per_second"], quality=quality(report))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--parent", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--updates", type=int, default=5000)
    cli.add_argument("--arm-seconds", type=int, default=330)
    cli.add_argument("--close-ablation", action="store_true", help="Test midpoint anchoring and close isolation in a 2×2 grid")
    opt = cli.parse_args()
    if not 100 <= opt.updates <= 20000 or not 60 <= opt.arm_seconds <= 3300:
        cli.error("Invalid trial workload")
    opt.output = opt.output.resolve()
    config, parent, provenance = parent_state(opt.parent.resolve())
    contract = config["execution_model"]
    policy = contract["relative_targets"]
    args = argparse.Namespace(**config["arguments"])
    for name in ("teacher", "calibration", "unique_release", "eligibility"):
        setattr(args, name, Path(getattr(args, name)).resolve())
    args.output, args.source_revision = opt.output, opt.source_revision
    args.resume = False
    args.midpoint_h01 = args.separate_trade_close = False
    args.loss_weights = v5.LossWeights(**contract["loss_weights"])
    args.relative_modes = output_layout(policy["price"], policy["activity"], policy["shape"])
    args.consistency_weight = contract["cross_timeframe"]["weight"]
    args.profile_sessions, args.profile_loss_samples, args.forecast_evidence = 0, True, False
    args.learning_rate, args.pass_cosine_floor = contract["schedule"]["start"], contract["schedule"]["end"]
    laptop_preflight(args)
    with v5.lease(opt.output):
        torch.set_num_threads(1)
        torch.set_float32_matmul_precision("highest")
        teacher, frozen = v5.teacher_for(args)
        units, release, _ = load_eligible_release(args.unique_release, args.eligibility, args.locality)
        with closing(units.index):
            if (frozen != contract["teacher"] or release["hash"] != contract["data"]["parent_hash"]
                    or units.index.seal["hash"] != contract["data"]["eligibility"]):
                raise ValueError("Trial authority differs from the parent")
            order = MixedRelease(units, args.mixed_sessions, args.batch_size).order_for_pass(parent["pass_index"])
            if v5.candidate_prefix(order, *parent["cursor"]) != parent["schedule_candidates"]:
                raise ValueError("Trial cursor differs from the parent")
            scales = None if opt.close_ablation else fit_scales(units)
            if scales:
                v5.write_json(opt.output / "training-calibration.json", dict(frames=NAMES, **scales))
            model = BarForecast(v5.Forecast()).cuda()
            model.load_state_dict(parent["model"])
            initial = evaluate(args, units, teacher, model, close_ablation=opt.close_ablation)
            del model
            version = "phase2-v6-close-trial-v1" if opt.close_ablation else "phase2-v6-timeframe-trial-v1"
            shared = dict(contract, source=opt.source_revision, version=version,
                          warm_start=provenance, matched_updates=opt.updates)
            comparison = dict(parent=provenance, initial=quality(initial), initial_loss=initial["loss"],
                              learning_rate=v5.cosine_by_pass(args.learning_rate, args.pass_cosine_floor,
                                                              parent["pass_index"], args.passes),
                              factors=dict(zip(NAMES, scales["factors"])) if scales else None, arms={}, complete=False)
            arms = (("close-control", None, False, False), ("midpoint", None, True, False),
                    ("separate-close", None, False, True), ("midpoint-separate", None, True, True)) if opt.close_ablation else (
                    ("control", None, False, False), ("scaled", scales["factors"], False, False))
            for name, factors, midpoint, separate in arms:
                if (opt.output / "STOP").exists():
                    raise InterruptedError("Trial STOP requested")
                gc.collect()
                torch.cuda.empty_cache()
                comparison["arms"][name] = run_arm(args, units, order, teacher, parent, shared,
                                                   name, factors, opt, None if midpoint else initial,
                                                   midpoint=midpoint, separate=separate)
                v5.write_json(opt.output / "comparison.json", comparison)
                print(json.dumps(dict(arm=name, **comparison["arms"][name]["training"])), flush=True)
            a, *others = [arm["training"] for arm in comparison["arms"].values()]
            if any(a[key] != other[key] for other in others
                   for key in ("cursor", "interval_origins", "schedule_candidates", "updates")):
                raise ValueError("Trial arms traversed different origins")
            comparison["complete"] = True
            v5.write_json(opt.output / "comparison.json", comparison)


if __name__ == "__main__":
    main()
