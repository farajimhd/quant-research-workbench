"""Qualify the frozen-encoder forecast batch and loader on matched sessions."""

import gc
import json
from statistics import median

import torch

from ..phase2_v5 import run_train as shared
from ..v5.checkpoint_transition_v1 import state_hash
from .mixed_data import MixedRelease


CLOSE = "close_trial/all/model_mae"
DOWN = "close_trial/all/model_down_recall_pct"
UP = "close_trial/all/model_up_recall_pct"


def select(rows, control):
    """Prefer the fastest replay that keeps the validation guardrails."""
    controls = [row for row in rows if (row["batch_size"],row["workers"],row["lanes"]) == control]
    reference = {key:median(row["evaluation"][key] for row in controls)
                 for key in ("loss",CLOSE,DOWN,UP)}
    eligible = []
    for key in dict.fromkeys((row["batch_size"],row["workers"],row["lanes"]) for row in rows):
        trials = [row for row in rows if (row["batch_size"],row["workers"],row["lanes"]) == key]
        score = {metric:median(row["evaluation"][metric] for row in trials) for metric in reference}
        if (key != control and (score["loss"] > 1.02*reference["loss"] or score[CLOSE] > 1.05*reference[CLOSE]
                                or min(score[DOWN]-reference[DOWN],score[UP]-reference[UP]) < -1)):
            continue
        eligible.append(dict(batch_size=key[0],workers=key[1],lanes=key[2],
                             origins_per_second=median(row["train"]["origins_per_second"] for row in trials)))
    return max(eligible,key=lambda row:row["origins_per_second"])


def profile(args, units, teacher, model, optimizer, saved, choices, *,
            session_type, gradients_type, evaluation_type):
    sessions = args.profile_sessions
    mix = args.mixed_sessions
    if sessions % (mix*units.locality):
        raise ValueError("Batch profile must cover complete locality blocks")
    args.profile_sessions = sessions//mix
    args.forecast_evidence = False
    control = (args.batch_size,args.workers,args.session_lanes)
    contract = saved["contract"]
    result = dict(complete=False,source=contract["source"],parent=contract["warm_start"],
                  encoder=contract["bar_encoder_handoff"],data=contract["data"]["hash"],
                  validation_batch_size=args.validation_batch_size,physical_sessions=sessions,runs=[])
    rows = result["runs"]
    for batch,workers,lanes in (control,*choices,control):
        args.batch_size, args.workers, args.session_lanes = batch,workers,lanes
        active = MixedRelease(units,mix,batch).order_for_pass(0)
        torch.cuda.reset_peak_memory_stats()
        training = shared.train_pass(args,active,teacher,model,optimizer,contract,saved=saved,
                                     session_type=session_type,gradients_type=gradients_type)
        if not training["interval_origins"] or (rows and
                training["interval_origins"] != rows[0]["train"]["interval_origins"]):
            raise ValueError("Batch profile arms saw different origin coverage")
        engine = evaluation_type(model,teacher,args)
        validation = shared.evaluate(units,model,teacher,args,0,evaluation=engine,session_type=session_type)
        if not validation or (rows and validation["origins"] != rows[0]["evaluation"]["origins"]):
            raise ValueError("Batch profile arms saw different validation coverage")
        row = dict(batch_size=batch,workers=workers,lanes=lanes,train=training,
                   state_sha256=state_hash(dict(model=model.state_dict(),optimizer=optimizer.state_dict())),
                   evaluation={key:validation[key] for key in
                               ("loss",CLOSE,DOWN,UP,"origins","seconds","origins_per_second")})
        if batch == control[0] and rows and row["state_sha256"] != rows[0]["state_sha256"]:
            raise ValueError("Same batch size failed exact optimizer parity across loaders")
        rows.append(row)
        shared.write_json(args.output/"batch-profile.json",result)
        print(json.dumps(row),flush=True)
        del engine
        gc.collect()
        torch.cuda.empty_cache()
    result.update(complete=True,selected=select(rows,control))
    shared.write_json(args.output/"batch-profile.json",result)
    print(json.dumps(result["selected"]),flush=True)
