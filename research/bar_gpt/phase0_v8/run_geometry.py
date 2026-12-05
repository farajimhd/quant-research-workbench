"""Fine-tune the pinned single-bar encoder with body, wick and OHLC losses."""

import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
import json
import math
from pathlib import Path
import random

import numpy as np
import torch

from ..phase2_v8.run_train import parent_checkpoint, pinned_encoder
from . import geometry, run_train as base


PASSES = 5
RATE = 5e-6
CONTINUATION_RATE = 2e-6


def continuation_state(root, contract):
    """Verify the final and best checkpoints from the completed parent segment."""
    original = base.read(root / "manifest.json")["execution_model"]
    expected = {key: value for key, value in contract.items() if key not in ("source", "schedule")}
    if any(original.get(key) != value for key, value in expected.items()):
        raise ValueError("Continuation changed the geometry objective, data, or training configuration")
    progress = base.read(root / "progress.json")
    if progress["state"] != "complete" or (root / "STOP").exists():
        raise ValueError("Continuation requires a completed parent segment")
    completed = original["schedule"]["passes"]
    last_path = root / "checkpoint_last.pt"
    last = base.shared.load_checkpoint(last_path, original)
    best = base.shared.load_checkpoint(root / "checkpoint_best.pt", original)
    validation = base.read(root / f"validation-pass-{completed}.json")
    if (last["cursor"] != [completed, 0, 0, 0] or not validation["full_split"]
            or last["step"] != validation["step"] or last["step"] != progress["saved_step"]
            or last["best"] != best["best"]):
        raise ValueError("Resume point does not match the completed full validation")
    receipt = base.read(last_path.with_suffix(".proof.json"))
    return last, best, dict(parent=str(root), step=last["step"], sha256=receipt["sha256"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase2-parent", type=Path, required=True)
    parser.add_argument("--physical-bars", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--continue-from", type=Path, help="Continue a completed geometry segment")
    parser.add_argument("--additional-passes", type=int, help="Number of full passes to append")
    parser.add_argument("--continuation-rate", type=float, help="Fixed learning rate for the appended passes")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.additional_passes is not None or args.continuation_rate is not None:
        if not args.continue_from:
            parser.error("Continuation settings require --continue-from")
    extra_passes = PASSES if args.additional_passes is None else args.additional_passes
    rate = CONTINUATION_RATE if args.continuation_rate is None else args.continuation_rate
    if extra_passes < 1 or not math.isfinite(rate) or rate <= 0:
        parser.error("Continuation requires a positive pass count and finite positive rate")
    args.output = args.output.resolve()
    args.phase2_parent = args.phase2_parent.resolve()
    args.physical_bars = args.physical_bars.resolve()
    if args.continue_from:
        args.continue_from = args.continue_from.resolve()
    args.device = "cuda"
    args.candle_geometry = True

    parent = base.read(args.phase2_parent / "manifest.json")
    prior = parent["execution_model"]
    _, stopped_parent = parent_checkpoint(args.phase2_parent, prior)
    handoff = prior["bar_encoder_handoff"]
    encoder_run = base.read(Path(handoff["path"]).parent / "manifest.json")
    dataset = base.read_dataset_seal(args.physical_bars / "dataset.json", encoder_run["dataset_source"])
    if dataset["hash"] != encoder_run["model"]["data"]["hash"]:
        raise ValueError("Geometry fine-tuning requires the pinned Phase 0 corpus")
    args.bar_encoder_run = Path(handoff["path"]).parent
    args.teacher = Path(parent["arguments"]["teacher"])
    args.calibration = Path(parent["arguments"]["calibration"])
    args.workers = encoder_run["arguments"]["workers"]
    args.validation_every = encoder_run["arguments"]["validation_every"]
    settings = {key: encoder_run["profile_settings"][key]
                for key in ("batch", "validation_batch", "bf16", "graph")}
    schedule = dict(passes=PASSES, kind="constant", start=RATE, end=RATE,
                    extension=dict(passes=PASSES, start=RATE, end=RATE, first_pass_index=0))
    contract = dict(source=args.source_revision, teacher=prior["teacher"], data=dataset["hash"],
                    objective=dict(version=geometry.POLICY, body=geometry.BODY_WEIGHT,
                                   wick=geometry.WICK_WEIGHT, ohlc=geometry.OHLC_WEIGHT,
                                   log_bps=geometry.LOG_BPS),
                    warm_start=handoff, stopped_forecast=stopped_parent, schedule=schedule,
                    optimizer="AdamW-fused", seed=base.SEED, settings=settings)
    if args.continue_from:
        last, best, extension = continuation_state(args.continue_from, contract)
        completed = last["cursor"][0]
        schedule = dict(schedule, passes=completed + extra_passes,
                        extension=dict(passes=extra_passes, start=rate, end=rate,
                                       first_pass_index=completed))
        contract.update(schedule=schedule, continuation=extension)
    config = dict(version="phase0-v8-candle-geometry-v1", source=args.source_revision,
                  execution_model=contract, model=dict(encoder_run["model"], schedule=schedule),
                  warm_start=handoff, teacher=prior["teacher"], dataset_source=encoder_run["dataset_source"],
                  progress_unit="bars", reporting="local", profile_settings=settings,
                  arguments=json.loads(json.dumps(vars(args), default=str)))
    base.laptop_preflight(args)
    torch.set_num_threads(1)
    torch.set_float32_matmul_precision("highest")
    random.seed(base.SEED)
    np.random.seed(base.SEED)
    torch.manual_seed(base.SEED)
    with base.shared.lease(args.output):
        manifest = args.output / "manifest.json"
        if args.resume:
            if base.read(manifest)["execution_model"] != contract:
                raise ValueError("Geometry resume changed its checkpoint contract")
        else:
            if args.continue_from:
                base.shared.save_checkpoint(args.output / "checkpoint_best.pt", dict(best, contract=contract))
                base.shared.save_checkpoint(args.output / "checkpoint_last.pt", dict(last, contract=contract))
            base.shared.write_json(manifest, config)
        reporter = base.shared.Reporter(args.output, config, "disabled", upload_files=False)
        stopped = lambda: (args.output / "STOP").exists() or (args.output.parent / "STOP").exists()
        try:
            teacher, proof = base.shared.teacher_for(args)
            if proof != contract["teacher"]:
                raise ValueError("The Phase 0 decoder identity changed")
            pinned_encoder(teacher, handoff, proof)
            base.enable_bar_encoder(teacher)
            base.train(args, teacher, dataset, args.physical_bars, settings, reporter, stopped,
                       contract, epochs=schedule["passes"])
            reporter.finish("complete")
        except InterruptedError:
            reporter.finish("stopped")
        except BaseException as error:
            reporter.finish("failed", str(error))
            raise


if __name__ == "__main__":
    main()
