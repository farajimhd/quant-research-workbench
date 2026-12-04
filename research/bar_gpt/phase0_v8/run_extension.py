"""Continue completed Phase 0 V8 for 20 passes on the same sealed bar pools."""

import os

os.environ.update(PYTHONDONTWRITEBYTECODE="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1")

import argparse
import json
from pathlib import Path
from shutil import copyfile

import torch

from ..phase2_v6.bar_encoder_handoff import best_encoder
from . import run_train as base


ADDITIONAL_PASSES = 20


def extension_state(args):
    parent = args.extension_parent
    original = base.read(parent/"manifest.json")
    if original.get("extension"):
        raise ValueError("The extension must start from the original ten-pass run")
    args.parent = Path(original["arguments"]["parent"])
    forecast, origin, _ = base.run_config(args)
    teacher = forecast["teacher"]
    _, best_proof = best_encoder(parent,teacher,origin)
    path = parent/"checkpoint_last.pt"
    last = torch.load(path,map_location="cpu",weights_only=False)
    last = base.shared.load_checkpoint(path,last["contract"])
    best = base.shared.load_checkpoint(parent/"checkpoint_best.pt",last["contract"])
    final_proof = base.read(path.with_suffix(".proof.json"))
    store = parent/"physical-bars"
    dataset = base.read_dataset_seal(store/"dataset.json",original["dataset_source"])
    if dataset["hash"] != last["contract"]["data"]:
        raise ValueError("The extension must reuse the original physical-bar corpus")
    schedule = dict(original["model"]["schedule"], passes=base.EPOCHS+ADDITIONAL_PASSES,
                    extension=dict(passes=ADDITIONAL_PASSES,start=args.start_lr,end=args.end_lr))
    extension = dict(parent=str(parent), last_sha256=final_proof["sha256"],
                     last_step=last["step"], inherited_best=best_proof)
    settings = dict(original["profile_settings"])
    if getattr(args,"batch_comparison",None):
        path = args.batch_comparison.resolve()
        result = base.read(path)
        if (not result["complete"] or result["source_checkpoint"] != final_proof["sha256"]
                or result["dataset"] != dataset["hash"] or result["start_lr"] != args.start_lr
                or result["validation_batch"] != settings["batch"]
                or result["selected"] not in (16384,32768,65536)):
            raise ValueError("Batch comparison does not match this continuation")
        settings.update(validation_batch=settings["batch"],batch=result["selected"])
        extension["batch_comparison"] = dict(path=str(path),sha256=base.shared.file_hash(path))
    contract = dict(last["contract"],source=args.source_revision,schedule=schedule,extension=extension)
    contract["batch"] = settings["batch"]
    args.workers = original["arguments"]["workers"]
    args.validation_every = original["arguments"]["validation_every"]
    config = dict(version=original["version"],progress_unit="bars",source=args.source_revision,
                  warm_start=origin,teacher=teacher,dataset_source=original["dataset_source"],
                  model=dict(original["model"],schedule=schedule),extension=extension,
                  profile_settings=settings,
                  arguments=json.loads(json.dumps(vars(args),default=str)))
    return config,contract,last,best,dataset,store


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--extension-parent",type=Path,required=True)
    cli.add_argument("--output",type=Path,required=True)
    cli.add_argument("--source-revision",required=True)
    cli.add_argument("--start-lr",type=float,default=5e-6)
    cli.add_argument("--end-lr",type=float,default=1e-6)
    cli.add_argument("--batch-comparison",type=Path)
    cli.add_argument("--resume",action="store_true")
    args = cli.parse_args()
    args.output = args.output.resolve()
    args.extension_parent = args.extension_parent.resolve()
    if args.start_lr < args.end_lr:
        cli.error("The continuation must use a nonincreasing learning rate")
    base.shared.cosine_by_pass(args.start_lr,args.end_lr,0,ADDITIONAL_PASSES)
    args.device = "cuda"
    config,contract,last,best,dataset,store = extension_state(args)
    base.laptop_preflight(args)
    output = args.output
    torch.set_num_threads(1)
    torch.set_float32_matmul_precision("highest")
    with base.shared.lease(output):
        manifest = output/"manifest.json"
        if args.resume:
            previous = base.read(manifest)
            for key in ("source","extension","warm_start","model","teacher"):
                if previous[key] != config[key]:
                    raise ValueError(f"Extension resume changed {key}")
        else:
            for number in range(1,base.EPOCHS+1):
                name = f"validation-pass-{number}.json"
                copyfile(args.extension_parent/name,output/name)
            copyfile(args.extension_parent/"validation-final.json",output/"validation-final.json")
            base.shared.save_checkpoint(output/"checkpoint_best.pt",dict(best,contract=contract))
            base.shared.save_checkpoint(output/"checkpoint_last.pt",dict(last,contract=contract))
            base.shared.write_json(manifest,config)
        reporter = base.shared.Reporter(output,config,"disabled",upload_files=False)
        stopped = lambda: (output/"STOP").exists() or (output.parent/"STOP").exists()
        try:
            if not args.resume:
                for number in range(1,base.EPOCHS+1):
                    report = base.read(output/f"validation-pass-{number}.json")
                    reporter.log(base.scalar_metrics(report,"validation/"),int(report["step"]))
            teacher, identity = base.shared.teacher_for(args)
            if identity != contract["teacher"]:
                raise ValueError("Extension teacher differs")
            base.enable_bar_encoder(teacher)
            base.train(args,teacher,dataset,store,config["profile_settings"],reporter,stopped,
                       contract,epochs=contract["schedule"]["passes"])
            reporter.finish("complete")
        except InterruptedError:
            reporter.finish("stopped")
        except BaseException as error:
            reporter.finish("failed",str(error))
            raise


if __name__ == "__main__":
    main()
