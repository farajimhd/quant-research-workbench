"""Repair a paused V8 run's reports using the recorded objective components."""

import json
from shutil import copyfile

from ..phase2_v5 import run_train as shared
from .validation_loss import objective_from_terms, repair_report


def read(path):
    return json.loads(path.read_text())


def repair_run(output, contract):
    """Preserve the input artifacts and rebind the best score without changing optimizer state."""
    archive = output/"validation-objective-repair"
    archive.mkdir(exist_ok=True)
    receipt = archive/"receipt.json"
    if receipt.is_file():
        return read(receipt)
    last_path, best_path = (output/f"checkpoint_{name}.pt" for name in ("last","best"))
    paths = sorted(output.glob("validation-pass-*.json"))
    paths.extend(output/name for name in ("validation-final.json","development-latest.json",
                                           "training-sample-latest.json") if (output/name).is_file())
    for path in [*paths,last_path,best_path,last_path.with_suffix(".proof.json"),best_path.with_suffix(".proof.json")]:
        target = archive/path.name
        if not target.is_file():
            copyfile(path,target)
    last = shared.load_checkpoint(archive/last_path.name,contract)
    best = shared.load_checkpoint(archive/best_path.name,contract)
    reports = {path:repair_report(read(archive/path.name)) for path in paths}
    finished = last["cursor"][0]
    complete = [report for path,report in reports.items() if path.name.startswith("validation-pass-")
                and report["data_pass"] <= finished]
    if sorted(report["data_pass"] for report in complete) != list(range(1,finished+1)):
        raise ValueError("Incomplete historical validation sequence")
    chosen = min(complete,key=lambda report:(report["loss"],report["data_pass"]))
    candidates = {state["step"]:state for state in (last,best)}
    if chosen["step"] not in candidates:
        raise ValueError("Corrected validation winner is not among the retained checkpoints")
    score = chosen["loss"]
    selected = candidates[chosen["step"]]
    if selected["cursor"] != [chosen["data_pass"],0,0,0]:
        raise ValueError("Corrected checkpoint cursor does not match its validation pass")
    corrections = {}
    journal = output/"metrics.jsonl"
    with journal.open(encoding="utf-8") as source:
        for line in source:
            if "price_loss" not in line or not any(scope in line for scope in
                    ('"validation/loss"','"development/loss"','"training_sample/loss"')):
                continue
            row = json.loads(line)
            for scope in ("validation","development","training_sample"):
                prefix = scope+"/"
                if prefix+"loss" not in row:
                    continue
                legacy = row.get(prefix+"legacy_reconstruction_loss",row[prefix+"loss"])
                terms = {key:row[prefix+key] for key in ("price_loss","activity_loss","coordinate_loss")}
                value = objective_from_terms(terms)
                corrections[row["step"],scope] = {
                    "step":row["step"],prefix+"loss":value,prefix+"objective_loss":value,
                    prefix+"legacy_reconstruction_loss":legacy,
                }
    with journal.open("a",encoding="utf-8") as sink:
        for row in corrections.values():
            sink.write(json.dumps(row,allow_nan=False)+"\n")
    for path,report in reports.items():
        shared.write_json(path,report)
    shared.save_checkpoint(best_path,dict(selected,best=score))
    shared.save_checkpoint(last_path,dict(last,best=score))
    result = dict(winner_step=chosen["step"],winner_pass=chosen["data_pass"],objective_loss=score,
                  previous_step=best["step"],last_step=last["step"],report_count=len(reports),
                  corrected_curve_points=len(corrections))
    shared.write_json(receipt,result)
    return result
