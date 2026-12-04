"""Bind the best completed Phase 0 V8 validation checkpoint to a V6 fork."""

import math

import torch

from ..phase2_v5 import run_train as shared
from ..phase0_v8.validation_loss import objective_from_terms
from .run_train import read


def best_encoder(root, teacher_proof, forecast_parent):
    """Verify completion and back the best pointer with all full-pass reports."""
    progress = read(root/"progress.json")
    manifest = read(root/"manifest.json")
    passes = manifest["model"]["schedule"]["passes"] if manifest.get("extension") else 10
    if passes not in (10,30,35):
        raise ValueError("Unrecognized Phase 0 V8 completion horizon")
    if (progress["state"] != "complete" or progress["epochs"] != passes
            or (root/"STOP").exists()):
        raise ValueError(f"Phase 0 V8 must finish all {passes} passes without a STOP marker")
    if (manifest["version"] != "phase0-v8-v29-single-bar" or manifest["teacher"] != teacher_proof
            or manifest["warm_start"] != forecast_parent):
        raise ValueError("Phase 0 V8 provenance differs from the pinned V6 parent")
    final = root/"checkpoint_last.pt"
    raw = torch.load(final,map_location="cpu",weights_only=False)
    contract = raw["contract"]
    end = shared.load_checkpoint(final,contract)
    if (end["cursor"] != [passes,0,0,0] or end["step"] != progress["saved_step"]
            or contract["teacher"] != teacher_proof or contract["data"] != manifest["model"]["data"]["hash"]):
        raise ValueError("Phase 0 V8 final checkpoint does not certify completion")
    reports = [read(root/f"validation-pass-{number}.json") for number in range(1,passes+1)]
    for number, report in enumerate(reports,1):
        if (not report["full_split"] or report["data_pass"] != number
                or report["bars"] != progress["validation_total"] or not math.isfinite(report["loss"])):
            raise ValueError(f"Invalid Phase 0 V8 full validation at pass {number}")
    chosen = min(reports,key=objective_from_terms)
    score = objective_from_terms(chosen)
    checkpoint = root/"checkpoint_best.pt"
    best = shared.load_checkpoint(checkpoint,contract)
    if (best["step"] != chosen["step"] or best["cursor"] != [chosen["data_pass"],0,0,0]
            or best["best"] not in (score,chosen["loss"]) or end["best"] != best["best"]):
        raise ValueError("Phase 0 V8 best checkpoint does not match its full-validation record")
    proof = read(checkpoint.with_suffix(".proof.json"))
    return best["model"], dict(path=str(checkpoint), sha256=proof["sha256"], step=best["step"],
                               pass_index=chosen["data_pass"], validation_loss=score)


def apply_encoder(teacher, weights):
    expected = {name: value for name,value in teacher.named_parameters()
                if name.startswith(("stem.","blocks.","readout."))}
    if set(expected) != set(weights):
        raise ValueError("Phase 0 V8 checkpoint parameters differ from the V29 single-bar encoder")
    with torch.no_grad():
        for name, value in expected.items():
            source = weights[name]
            if source.shape != value.shape or source.dtype != value.dtype or not torch.isfinite(source).all():
                raise ValueError(f"Invalid Phase 0 V8 encoder tensor: {name}")
            value.copy_(source)
    teacher.requires_grad_(False).eval()
