"""Compare three batch sizes on two matched training prefixes before Phase 0 continuation."""

import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
import copy
from pathlib import Path
from statistics import mean
from time import perf_counter

import torch

from . import run_train as base
from .run_extension import extension_state


BATCHES = (16384,32768,65536)
BLOCKS = 768
PREFIXES = (0,4500)
FRAMES = ("1s","10s","1m","1h","daily")


def benchmark_arm(args, teacher, dataset, store, setting, saved, first, reporter, stopped):
    named = {key:p for key,p in teacher.named_parameters() if p.requires_grad}
    with torch.no_grad():
        for key,param in named.items():
            param.copy_(saved["model"][key])
    optimizer = torch.optim.AdamW(named.values(),lr=args.start_lr,fused=True)
    optimizer.load_state_dict(copy.deepcopy(saved["optimizer"]))
    for group in optimizer.param_groups:
        group["lr"] = args.start_lr
    base.shared.restore_rng(saved["rng"])
    batch = setting["batch"]
    update = base.Update(teacher,optimizer,batch,bf16=setting["bf16"],graph=setting["graph"])
    stream = base.batches(store,dataset["parts"][0],args.workers,seed=base.SEED+base.EPOCHS,
                          cursor=(first,0),cap=first+BLOCKS,packed=True)
    count = bars = steps = 0
    started = perf_counter()
    try:
        for index,pack in stream:
            if stopped():
                raise InterruptedError("Batch comparison paused")
            values = base.prepare_packed_host(teacher,pack)[:3]
            rng = torch.Generator(device="cuda").manual_seed(base.SEED+base.EPOCHS*100_000_019+index)
            order = torch.randperm(len(values[0]),device="cuda",generator=rng)
            for start in range(0,len(order),batch):
                indices = order[start:start+batch]
                update(*(value[indices] for value in values))
                steps += 1
            bars += len(order)
            count += 1
            if count % 32 == 0:
                reporter.update(done=bars,step=steps,windows_per_second=bars/(perf_counter()-started))
    finally:
        stream.close()
    torch.cuda.synchronize()
    elapsed = perf_counter()-started
    if count != BLOCKS:
        raise ValueError("Comparison failed to cover its complete training prefix")
    report = base.evaluate(teacher,dataset["parts"][1],args,store,setting["bf16"],
                           saved["step"]+steps,base.EPOCHS+1,reporter,stopped,full=True,
                           batch=setting["validation_batch"])
    return dict(bars=bars,blocks=count,optimizer_updates=steps,bars_per_second=bars/elapsed,
                loss=report["loss"],validation_bars=report["bars"],
                trade_close_mae={f:report.get(f"raw_mae/{f}/trade_close") for f in FRAMES},
                trade_direction_pct={f:report.get(f"candle/{f}/trade/moving_direction_pct") for f in FRAMES})


def select_batch(replicates):
    """Require a loss improvement over production on both matched prefixes."""
    loss = {batch:[row[str(batch)]["loss"] for row in replicates] for batch in BATCHES}
    reference = BATCHES[-1]
    eligible = [batch for batch in BATCHES[:-1]
                if all(a < b for a,b in zip(loss[batch],loss[reference]))]
    return min([reference,*eligible],key=lambda batch:mean(loss[batch]))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--extension-parent",type=Path,required=True)
    cli.add_argument("--output",type=Path,required=True)
    cli.add_argument("--source-revision",required=True)
    cli.add_argument("--start-lr",type=float,default=5e-6)
    args = cli.parse_args()
    args.output = args.output.resolve()
    args.extension_parent = args.extension_parent.resolve()
    args.device, args.resume, args.end_lr = "cuda",False,1e-6
    config,contract,last,_,dataset,store = extension_state(args)
    base.laptop_preflight(args)
    output = args.output
    torch.set_num_threads(1)
    torch.set_float32_matmul_precision("highest")
    with base.shared.lease(output):
        cfg = dict(version="phase0-v8-batch-comparison",progress_unit="bars",source=args.source_revision)
        base.shared.write_json(output/"manifest.json",cfg)
        reporter = base.shared.Reporter(output,cfg,"disabled",upload_files=False)
        stopped = lambda: (output/"STOP").exists() or (output.parent/"STOP").exists()
        try:
            teacher, identity = base.shared.teacher_for(args)
            if identity != contract["teacher"]:
                raise ValueError("Comparison teacher differs")
            base.enable_bar_encoder(teacher)
            settings = dict(config["profile_settings"],validation_batch=config["profile_settings"]["batch"])
            result = dict(complete=False,source_checkpoint=config["extension"]["last_sha256"],
                          source_step=last["step"],dataset=dataset["hash"],start_lr=args.start_lr,
                          validation_batch=settings["validation_batch"],prefixes=list(PREFIXES),replicates=[])
            for replicate,first in enumerate(PREFIXES,1):
                arms = {}
                for batch in BATCHES if replicate==1 else reversed(BATCHES):
                    args.output = output/f"prefix-{replicate}-batch-{batch}"
                    args.output.mkdir()
                    reporter.update(stage=f"Prefix {replicate} · batch {batch:,}",done=0,step=0)
                    arms[str(batch)] = benchmark_arm(args,teacher,dataset,store,dict(settings,batch=batch),
                                                     last,first,reporter,stopped)
                    base.shared.write_json(args.output/"measurements.json",arms[str(batch)])
                if len({row["bars"] for row in arms.values()}) != 1:
                    raise ValueError("Batch comparison arms saw different training coverage")
                result["replicates"].append(arms)
                base.shared.write_json(output/"comparison.json",result)
            result.update(complete=True,selected=select_batch(result["replicates"]))
            base.shared.write_json(output/"comparison.json",result)
            reporter.finish("complete")
        except InterruptedError:
            reporter.finish("stopped")
        except BaseException as error:
            reporter.finish("failed",str(error))
            raise


if __name__ == "__main__":
    main()
