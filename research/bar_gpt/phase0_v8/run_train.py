"""Train the V6 bar encoder on certified Phase 2 bar pools."""
import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
from functools import partial
import itertools
import json
import math
from pathlib import Path
import random
import shutil
from statistics import median
from time import perf_counter

import numpy as np
import torch

from ..phase2_v5 import run_train as shared
from ..phase2_v5.data import prefetch_sessions
from ..phase2_v6.run_eligible import laptop_preflight, parent_state
from .data import bar_group, prepared_blocks, read_block, source_groups
from .model import enable_bar_encoder
from .train import (Evaluation, Update, learning_rate, pack_records, prepare,
                    prepare_packed_host)
from .validation_loss import objective_from_terms


SEED = 51771
EPOCHS = 10
BLOCK = 262144


def read(path):
    return json.loads(path.read_text())


def run_config(args):
    parent, _, checkpoint = parent_state(args.parent)
    settings = parent["arguments"]
    args.teacher = Path(settings["teacher"])
    args.calibration = Path(settings["calibration"])
    return parent["execution_model"], checkpoint, Path(settings["unique_release"])


def resume_manifest(old, config, args, store):
    for key in ("version", "warm_start", "dataset_source"):
        if old[key] != config[key]:
            raise ValueError(f"Resume manifest differs: {key}")
    if old["arguments"]["pilot_groups"] != args.pilot_groups:
        raise ValueError("Pilot and full run cannot share an identity")
    previous = old.get("execution_source", old["source"])
    if previous == args.source_revision and not (args.upgrade_preparation_from or args.upgrade_training_from):
        return old
    if args.upgrade_training_from:
        if (not args.resume or args.pilot_groups or args.upgrade_training_from != previous
                or previous == args.source_revision or not (store/"dataset.json").is_file()
                or not (args.output/"checkpoint_last.pt").is_file()
                or not (args.output/"checkpoint_last.proof.json").is_file()):
            raise ValueError("A training pipeline upgrade requires the sealed dataset and a resumable checkpoint")
        old.setdefault("training_contract_source", previous)
        old["execution_source"] = args.source_revision
        old.setdefault("training_pipeline_revisions", []).append(
            dict(previous=previous, revision=args.source_revision))
        return old
    if (not args.resume or args.upgrade_preparation_from != previous
            or previous == args.source_revision or args.pilot_groups
            or (store/"dataset.json").exists()
            or any(args.output.glob("checkpoint*"))):
        raise ValueError("A source change requires an explicit preparation-only upgrade before dataset sealing")
    # Existing part receipts still bind the exact same source, layout, and rows.
    old["execution_source"] = args.source_revision
    old.setdefault("preparation_revisions", []).append(
        dict(previous=previous, revision=args.source_revision))
    return old


def scalar_metrics(report, prefix):
    return {prefix + key: float(value) for key, value in {**report["metrics"], **report}.items()
            if isinstance(value, (float, int, np.number)) and math.isfinite(value)}


def read_dataset_seal(path, release):
    dataset = read(path)
    expected = dataset.pop("hash")
    if (dataset["source"] != release["hash"] or dataset["layout"] != 1
            or shared.digest(dataset) != expected):
        raise ValueError("Prepared dataset source or layout changed")
    dataset["hash"] = expected
    return dataset


def preparation(args, source, release, groups, store, reporter, stopped, limit=0):
    """Cache the bar union once, with a restart boundary at each instrument."""
    seal = store / ("pilot.json" if limit else "dataset.json")
    if seal.is_file():
        return read_dataset_seal(seal,release)
    groups = sorted(groups, key=lambda row: (row[0] == 0, len(row[2]) if limit else -len(row[2]), row[1]))
    if limit:
        groups = [g for split in (1,0) for g in [row for row in groups if row[0]==split][:limit]]
    load = partial(bar_group, source, store, authority=release["hash"], stopped=stopped)
    parts = [[], []]
    counts = [dict(sessions=0, read=0, other_year=0, accepted_exposures=0, unique=0) for _ in parts]
    expected = sum(len(group[2]) for group in groups)
    done = 0
    started = perf_counter()
    reporter.update(stage="Preparing bar pools", preparation_total=expected, preparation_done=0)
    for index, proof in enumerate(prefetch_sessions(groups, load, args.prepare_workers), 1):
        split = proof["split"]
        parts[split].extend(proof["parts"])
        row = counts[split]
        row["sessions"] += proof["sessions"]
        for name, value in proof["counts"].items():
            row[name] += value
        done += proof["sessions"]
        reporter.update(preparation_done=done, preparation_groups=index,
                        preparation_groups_total=len(groups),
                        preparation_rate=done/max(.001,perf_counter()-started))
        if index % 25 == 0 or index == len(groups):
            if shutil.disk_usage(store).free < 40 * 2**30:
                raise OSError("Physical-bar preparation reached the 40 GiB runtime reserve")
            reporter.log({"prep/sessions":done,"prep/groups":index,"prep/train_bars":counts[0]["unique"],
                          "prep/validation_bars":counts[1]["unique"]},0)
        if stopped():
            raise InterruptedError("Preparation paused")
    if done != expected or not all(row["unique"] for row in counts):
        raise ValueError("Incomplete bar-pool coverage")
    result = dict(layout=1, source=release["hash"], counts=counts, parts=parts)
    result["hash"] = shared.digest(result)
    shared.write_json(seal,result)
    return result


def batches(store, parts, workers, *, seed, cursor=(0,0), cap=None, packed=False):
    blocks = prepared_blocks(parts, seed=seed, max_bars=BLOCK)
    blocks = itertools.islice(enumerate(blocks), cursor[0], cap)

    def load(index, block):
        rows = read_block(store,block)
        return index, pack_records(rows) if packed else rows

    return prefetch_sessions(blocks, load, workers)


def evaluate(teacher, parts, args, store, bf16, step, epoch, reporter, stopped, *, full, batch,
             training_sample=False):
    scorer = Evaluation("cuda",candle_geometry=getattr(args,"candle_geometry",False))
    started = perf_counter()
    count = 0
    scope = "validation" if full else "training" if training_sample else "development"
    size = sum(p["bars"] for p in parts)
    if full:
        reporter.update(stage="full validation", validation_sessions=0, validation_done=0)
    batch = max(64, batch//64*64)
    for _, records in batches(store,parts,args.workers,seed=SEED+100,cap=None if full else 2):
        values = prepare(teacher,records)
        offset = 0
        for frame in sorted({f for f,_ in records}):
            size_for_frame = sum(len(rows) for f,rows in records if f == frame)
            end = offset + size_for_frame
            aligned = end - size_for_frame%64
            # Packing changes metric reduction only: the model still sees each
            # bar independently and the remaining rows are evaluated unpadded.
            for start in range(offset,aligned,batch):
                scorer.add(teacher,tuple(x[start:min(start+batch,aligned)] for x in values),bf16,width=64)
            if aligned < end:
                scorer.add(teacher,tuple(x[aligned:end] for x in values),bf16)
            count += size_for_frame
            offset = end
        if full:
            reporter.update(validation_sessions=count,validation_done=count)
        if stopped():
            raise InterruptedError("Evaluation paused")
    report = scorer.result()
    if full and count != size:
        raise ValueError("Full evaluation coverage changed")
    seconds = perf_counter()-started
    report.update(scalar_metrics(report,""))
    report.update(scope=scope,step=step,data_pass=epoch,seconds=seconds,origins_per_second=count/seconds,progress_unit="bars",
                  full_split=full)
    name = "validation-final" if full else "training-sample-latest" if training_sample else "development-latest"
    shared.write_json(args.output/f"{name}.json",report)
    if full and step:
        shared.write_json(args.output/f"validation-pass-{epoch}.json",report)
    reporter.log(scalar_metrics(report,("training_sample" if training_sample else scope)+"/"),step)
    return report


def profile(teacher, sample, args):
    """Compare actual forward/backward/update, with matched initial weights."""
    settings = []
    named = {k:p for k,p in teacher.named_parameters() if p.requires_grad}
    initial = {k:p.detach().clone() for k,p in named.items()}
    for batch, graph in ((8192,False),(8192,True),(32768,False),(32768,True),(65536,True)):
        if batch > len(sample[0]):
            continue
        try:
            with torch.no_grad():
                for k,p in named.items():
                    p.copy_(initial[k])
            torch.cuda.reset_peak_memory_stats()
            opt = torch.optim.AdamW(named.values(),lr=learning_rate(0),fused=True)
            step = Update(teacher,opt,batch,bf16=False,graph=graph)
            offsets = list(range(0,len(sample[0])-batch+1,batch))
            for ix in range(3):
                start = offsets[ix%len(offsets)]
                step(*(x[start:start+batch] for x in sample[:3]))
            torch.cuda.synchronize()
            speeds = []
            for _ in range(3):
                started = perf_counter()
                for ix in range(12):
                    start = offsets[ix%len(offsets)]
                    outcome = step(*(x[start:start+batch] for x in sample[:3]))
                torch.cuda.synchronize()
                speeds.append(12*batch/(perf_counter()-started))
            settings.append(dict(batch=batch,graph=graph,bf16=False,bars_per_second=median(speeds),
                                 allocated_gib=torch.cuda.max_memory_allocated()/2**30,
                                 loss=float(outcome[0])))
        except (RuntimeError, FloatingPointError) as error:
            settings.append(dict(batch=batch,graph=graph,error=str(error)))
        finally:
            step = opt = outcome = None
            torch.cuda.empty_cache()
    with torch.no_grad():
        for k,p in named.items():
            p.copy_(initial[k])
            p.grad = None
    choices = [value for value in settings if "bars_per_second" in value]
    if not choices:
        raise RuntimeError(f"No working training profile: {settings}")
    result = dict(choices=settings,selected=max(choices,key=lambda value:value["bars_per_second"]))
    shared.write_json(args.output/"profile.json",result)
    return result["selected"]


def train(args, teacher, dataset, store, setting, reporter, stopped, contract, *, epochs=None):
    epochs = EPOCHS if epochs is None else epochs
    continuation = contract.get("schedule",{}).get("extension")
    batch, bf16 = setting["batch"], setting["bf16"]
    validation_batch = setting.get("validation_batch",batch)
    named = {k:p for k,p in teacher.named_parameters() if p.requires_grad}
    opt = torch.optim.AdamW(named.values(),lr=learning_rate(0),fused=True)
    candle_geometry = getattr(args,"candle_geometry",False)
    update = Update(teacher,opt,batch,bf16=bf16,graph=setting["graph"],candle_geometry=candle_geometry)
    path = args.output/"checkpoint_last.pt"
    step, epoch, block_index, offset, consumed, best = 0, 0, 0, 0, 0, None
    if Path(path).exists():
        saved = shared.load_checkpoint(path,contract)
        if set(saved["model"]) != set(named):
            raise ValueError("Trainable bar encoder state differs")
        with torch.no_grad():
            for name, p in named.items():
                p.copy_(saved["model"][name])
        opt.load_state_dict(saved["optimizer"])
        shared.restore_rng(saved["rng"])
        step, best = saved["step"], saved["best"]
        epoch, block_index, offset, consumed = saved["cursor"]

    def save(target=path):
        shared.save_checkpoint(target,dict(model={key:p.detach().cpu() for key,p in named.items()},
            optimizer=opt.state_dict(), rng=shared.rng_state(), step=step,
            contract=contract,cursor=[epoch,block_index,offset,consumed],best=best))
        reporter.update(saved_step=step)

    total = dataset["counts"][0]["unique"]
    if not path.exists():
        save()
    last_report, last_count, loader_wait = perf_counter(), 0, 0.
    reporter.update(step=step,saved_step=step,epoch=min(epoch+1,epochs),epochs=epochs,
                    pass_origins_total=total, pass_origins_done=consumed,
                    done=epoch*total+consumed,total=epochs*total,validation_total=dataset["counts"][1]["unique"])
    try:
        if step == 0 and not (args.output/"development-latest.json").is_file():
            reporter.update(stage="development")
            evaluate(teacher,dataset["parts"][1],args,store,bf16,0,1,reporter,stopped,full=False,batch=validation_batch)
        while epoch < epochs:
            if continuation is None:
                lr = learning_rate(epoch)
            elif continuation["start"] == continuation["end"]:
                lr = continuation["start"]
            else:
                lr = shared.cosine_by_pass(continuation["start"],continuation["end"],
                                           epoch-continuation.get("first_pass_index",EPOCHS),
                                           continuation["passes"])
            for group in opt.param_groups:
                group["lr"] = lr
            reporter.update(stage="training",epoch=epoch+1,pass_origins_done=consumed,
                            learning_rate=lr, validation_sessions=0, validation_done=0)
            loader = iter(batches(store,dataset["parts"][0],args.workers,
                                  seed=SEED+epoch,cursor=(block_index,offset),packed=True))
            last_report, last_count = perf_counter(), epoch*total+consumed
            while not stopped():
                waited = perf_counter()
                following = next(loader,None)
                loader_wait += perf_counter()-waited
                if following is None:
                    break
                index, packed = following
                values = prepare_packed_host(teacher,packed)[:3]
                rng = torch.Generator(device="cuda").manual_seed(SEED+epoch*100_000_019+index)
                order = torch.randperm(len(values[0]),device="cuda",generator=rng)
                for start in range(offset,len(order),batch):
                    if stopped():
                        break
                    IDs = order[start:start+batch]
                    outcome = update(*(x[IDs] for x in values))
                    step += 1
                    offset = start+len(IDs)
                    consumed += len(IDs)
                    if offset == len(order):
                        block_index,offset = index+1,0
                    if step==1 or step%100==0:
                        seen = epoch*total+consumed
                        now = perf_counter()
                        rate = (seen-last_count)/max(.001,now-last_report)
                        value, norm, price, activity, coordinate, *geometry_parts = outcome.tolist()
                        metrics = {"train/loss":value,"train/gradient_norm":norm,
                            "train/price_loss":price,"train/activity_loss":activity,
                            "train/coordinate_loss":coordinate,"train/origins":seen,
                            "train/origins_per_second":rate,"train/learning_rate":lr,
                            "train/loader_wait_seconds":loader_wait}
                        if candle_geometry:
                            metrics.update(zip(("train/body_loss","train/wick_loss","train/ohlc_loss"),geometry_parts))
                        reporter.log(metrics,step)
                        reporter.update(step=step,done=seen,pass_origins_done=consumed,
                                        windows_per_second=rate,loss=value)
                        last_report,last_count,loader_wait=now,seen,0.
                    if step%1000==0:
                        save()
                    if step%args.validation_every==0:
                        reporter.update(stage="development")
                        evaluate(teacher,dataset["parts"][1],args,store,bf16,step,epoch+1,
                                 reporter,stopped,full=False,batch=validation_batch)
                        reporter.update(stage="training")
                        last_report,last_count=perf_counter(),epoch*total+consumed
                if stopped():
                    break
            loader.close()
            if stopped():
                raise InterruptedError("Training paused")
            if consumed != total:
                raise ValueError(f"Pass coverage {consumed} differs from sealed {total}")
            reporter.update(step=step,done=(epoch+1)*total,pass_origins_done=total)
            save()
            result = evaluate(teacher,dataset["parts"][1],args,store,bf16,step,epoch+1,
                              reporter,stopped,full=True,batch=validation_batch)
            reporter.update(stage="training sample")
            evaluate(teacher,dataset["parts"][0],args,store,bf16,step,epoch+1,
                     reporter,stopped,full=False,batch=validation_batch,training_sample=True)
            score = objective_from_terms(result)
            new_best = best is None or score < best
            if new_best:
                best = score
            epoch,block_index,offset,consumed = epoch+1,0,0,0
            save()
            if new_best:
                save(args.output/"checkpoint_best.pt")
    except InterruptedError:
        save()
        reporter.update(step=step, done=epoch*total+consumed, pass_origins_done=consumed)
        raise


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--parent", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--source-revision", required=True)
    cli.add_argument("--resume", action="store_true")
    upgrade = cli.add_mutually_exclusive_group()
    upgrade.add_argument("--upgrade-preparation-from",
                         help="On resume, acknowledge the previous revision before changing only preparation")
    upgrade.add_argument("--upgrade-training-from",
                         help="Resume a verified checkpoint after a bit-exact training pipeline change")
    cli.add_argument("--pilot-groups",type=int,default=0)
    cli.add_argument("--prepare-workers",type=int,default=12)
    cli.add_argument("--workers",type=int,default=6)
    cli.add_argument("--validation-every",type=int,default=2000)
    args = cli.parse_args()
    if not 1<=args.prepare_workers<=24 or not 1<=args.workers<=16 or args.validation_every<1 or args.pilot_groups<0:
        cli.error("Invalid loader, cadence or pilot options")
    args.output= args.output.resolve()
    if (args.upgrade_preparation_from or args.upgrade_training_from) and not (
            args.resume and (args.output/"manifest.json").is_file()):
        cli.error("An execution upgrade requires an existing run and --resume")
    args.device = "cuda"
    args.parent = args.parent.resolve()
    parent, checkpoint, certificate = run_config(args)
    laptop_preflight(args)
    store = args.output/"physical-bars"
    stopped = lambda: (args.output/"STOP").exists() or (args.output.parent/"STOP").exists()
    torch.set_num_threads(1)
    random.seed(SEED)
    np.random.seed(SEED)
    torch.manual_seed(SEED)
    with shared.lease(args.output):
        source, release, groups = source_groups(certificate)
        if release["hash"] != parent["data"].get("parent_hash",parent["data"]["hash"]):
            raise ValueError("V6 parent and physical bar catalog disagree")
        config = dict(version="phase0-v8-v29-single-bar",progress_unit="bars",source=args.source_revision,
                      warm_start=checkpoint, dataset_source=release,
                      arguments={k:str(v) if isinstance(v,Path) else v for k,v in vars(args).items()},
                      model=dict(schedule=dict(kind="cosine_once_per_completed_pass",passes=EPOCHS,start=1e-5,end=1e-6)))
        write = args.output/"manifest.json"
        if write.exists():
            config = resume_manifest(read(write),config,args,store)
        shared.write_json(write,config)
        reporter = shared.Reporter(args.output,config,"disabled",upload_files=False)
        try:
            reporter.update(step=0,epochs=EPOCHS,epoch=1)
            pilot = preparation(args,source,release,groups,store,reporter,stopped,limit=args.pilot_groups or 12)
            if stopped():
                raise InterruptedError("Run paused")
            teacher, handoff = shared.teacher_for(args)
            if handoff != parent["teacher"]:
                raise ValueError("V6 bar-encoder handoff differs")
            enable_bar_encoder(teacher)
            selected = args.output/"profile.json"
            if not selected.exists():
                reporter.update(stage="Profiling single-bar updates")
                train_parts = sorted(pilot["parts"][0], key=lambda p:p["bars"],reverse=True)
                # Feed real source bars across timeframes to the fixed-shape GPU profiler.
                sample_parts = train_parts[:128]
                profile_block = next(prepared_blocks(sample_parts,seed=SEED,max_bars=BLOCK))
                sample = prepare(teacher,read_block(store,profile_block))
                profile(teacher,sample,args)
                del sample
            setting = read(selected)["selected"]
            config["teacher"] = handoff
            config["trainable_parameters"] = sum(p.numel() for p in teacher.parameters() if p.requires_grad)
            config["embedding_dimension"] = 32
            if args.pilot_groups:
                evaluate(teacher,pilot["parts"][1],args,store,setting["bf16"],0,1,reporter,stopped,
                         full=True,batch=setting["batch"])
                reporter.finish("qualification_complete")
                return
            dataset = preparation(args,source,release,groups,store,reporter,stopped)
            config["model"]["data"] = dict(hash=dataset["hash"], split_counts=[
                dict(split=split,eligible=row["unique"],sessions=row["sessions"])
                for split,row in enumerate(dataset["counts"])])
            config["profile_settings"] = setting
            shared.write_json(write,config)
            contract = dict(source=config.get("training_contract_source",args.source_revision),
                            teacher=handoff, data=dataset["hash"],
                            optimizer="AdamW-fused",objective="log-native-huber-coordinates-v1",
                            batch=setting["batch"],bf16=setting["bf16"],seed=SEED,
                            schedule=config["model"]["schedule"])
            train(args,teacher,dataset,store,setting,reporter,stopped,contract)
            reporter.finish("complete")
        except InterruptedError:
            reporter.finish("stopped")
        except BaseException as error:
            reporter.finish("failed",str(error))
            raise


if __name__ == "__main__":
    main()
