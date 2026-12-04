from argparse import Namespace

import pytest
import torch

from . import run_extension as extension
from .run_batch_comparison import select_batch


def test_extension_keeps_final_optimizer_and_earlier_best(tmp_path, monkeypatch):
    parent = tmp_path/"original"
    store = parent/"physical-bars"
    store.mkdir(parents=True)
    shared = extension.base.shared
    dataset = dict(layout=1,source="original-release",parts=[],counts=[])
    dataset["hash"] = shared.digest(dataset)
    shared.write_json(store/"dataset.json",dataset)
    teacher, forecast = {"step":7}, {"step":15}
    schedule = dict(kind="cosine_once_per_completed_pass",passes=10,start=1e-5,end=1e-6)
    contract = dict(source="base",teacher=teacher,data=dataset["hash"],schedule=schedule)
    manifest = dict(version="phase0-v8-v29-single-bar",warm_start=forecast,teacher=teacher,
                    arguments=dict(parent=str(tmp_path/"forecast"),workers=6,validation_every=2000),
                    dataset_source={"hash":"original-release"},profile_settings={"batch":4},
                    model=dict(schedule=schedule,data=dict(hash=dataset["hash"])))
    shared.write_json(parent/"manifest.json",manifest)
    shared.write_json(parent/"progress.json",dict(state="complete",epochs=10,saved_step=50,validation_total=16))
    for number in range(1,11):
        score = .1 if number==4 else .2
        shared.write_json(parent/f"validation-pass-{number}.json",
                          dict(full_split=True,data_pass=number,bars=16,step=5*number,
                               loss=score,price_loss=2*score,activity_loss=0.,coordinate_loss=0.))
    for name,number in (("best",4),("last",10)):
        shared.save_checkpoint(parent/f"checkpoint_{name}.pt",
                               dict(contract=contract,model={"readout.weight":torch.tensor([number])},
                                    optimizer={"state":{0:{"step":torch.tensor(number)}}},
                                    step=5*number,cursor=[number,0,0,0],best=.1))
    monkeypatch.setattr(extension.base,"run_config",lambda args: ({"teacher":teacher},forecast,None))
    args = Namespace(extension_parent=parent,source_revision="extension",start_lr=5e-6,end_lr=1e-6)
    config, continued, last, best, sealed, reused = extension.extension_state(args)
    assert reused == store and sealed == dataset
    assert continued["schedule"]["passes"] == 30
    cosine = continued["schedule"]["extension"]
    rates = [shared.cosine_by_pass(cosine["start"],cosine["end"],i,cosine["passes"]) for i in range(20)]
    assert rates[0] == 5e-6 and rates[-1] == 1e-6
    assert all(next_rate < rate for rate,next_rate in zip(rates,rates[1:]))
    assert last["cursor"] == [10,0,0,0] and last["optimizer"]["state"][0]["step"].item() == 10
    assert best["step"] == config["extension"]["inherited_best"]["step"] == 20

    prior = tmp_path/"continuation"
    prior.mkdir()
    config["profile_settings"] = {"batch":32768,"validation_batch":65536}
    config["extension"]["batch_comparison"] = {"sha256":"selection"}
    shared.write_json(prior/"manifest.json",config)
    shared.write_json(prior/"progress.json",dict(state="complete",epochs=30,saved_step=150,validation_total=16))
    for number in range(1,31):
        score = .1 if number==4 else .2
        shared.write_json(prior/f"validation-pass-{number}.json",
                          dict(full_split=True,data_pass=number,bars=16,step=5*number,
                               loss=score,price_loss=2*score,activity_loss=0.,coordinate_loss=0.))
    shared.save_checkpoint(prior/"checkpoint_last.pt",
                           dict(last,contract=continued,step=150,cursor=[30,0,0,0]))
    shared.save_checkpoint(prior/"checkpoint_best.pt",dict(best,contract=continued))
    args = Namespace(extension_parent=prior,source_revision="follow-up",
                     start_lr=1e-6,end_lr=1e-6,additional_passes=5)
    config, new_contract, last, best, sealed, reused = extension.extension_state(args)
    assert reused == store and sealed == dataset
    assert new_contract["schedule"]["passes"] == 35
    assert new_contract["schedule"]["extension"] == dict(passes=5,first_pass_index=30,start=1e-6,end=1e-6)
    assert config["profile_settings"] == {"batch":32768,"validation_batch":65536}
    assert config["extension"]["batch_comparison"] == {"sha256":"selection"}
    assert last["step"] == 150 and best["step"] == 20
    args.start_lr = 5e-6
    with pytest.raises(ValueError,match="fixed 1e-6"):
        extension.extension_state(args)


def test_smaller_batch_must_improve_both_matched_prefixes():
    first = {"16384":{"loss":.09},"32768":{"loss":.13},"65536":{"loss":.15}}
    second = {"16384":{"loss":.16},"32768":{"loss":.14},"65536":{"loss":.15}}
    assert select_batch([first,second]) == 32768
    second["32768"]["loss"] = .15
    assert select_batch([first,second]) == 65536
