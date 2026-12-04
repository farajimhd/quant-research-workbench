import pytest
import torch

from .bar_encoder_handoff import apply_encoder, best_encoder, shared


def test_best_encoder_requires_completion_and_uses_lowest_full_pass(tmp_path):
    teacher = {"step":737269}
    parent = {"step":1581832}
    contract = {"teacher":teacher, "data":"sealed"}
    shared.write_json(tmp_path/"manifest.json", {
        "version":"phase0-v8-v29-single-bar", "teacher":teacher,
        "warm_start":parent, "model":{"data":{"hash":"sealed"}},
    })
    status = {"state":"running", "epochs":10, "saved_step":100, "validation_total":64}
    shared.write_json(tmp_path/"progress.json",status)
    with pytest.raises(ValueError,match="finish all 10"):
        best_encoder(tmp_path,teacher,parent)

    for number in range(1,11):
        score = 1.0 if number == 3 else 2.0
        shared.write_json(tmp_path/f"validation-pass-{number}.json", {
            "bars":64, "data_pass":number, "step":10*number, "full_split":True,
            "loss":score, "price_loss":2*score,"activity_loss":0.,"coordinate_loss":0.,
        })

    def save(name, number):
        shared.save_checkpoint(tmp_path/f"checkpoint_{name}.pt", {
            "model":{"readout.weight":torch.tensor([float(number)])}, "optimizer":{"state":{}},
            "cursor":[number,0,0,0], "step":10*number, "contract":contract, "best":1.0,
        })

    save("last",10)
    save("best",3)
    shared.write_json(tmp_path/"progress.json",dict(status,state="complete"))
    weights, proof = best_encoder(tmp_path,teacher,parent)
    assert proof["step"] == 30 and proof["validation_loss"] == 1.0
    assert weights["readout.weight"].item() == 3.0
    save("best",10)
    with pytest.raises(ValueError,match="does not match"):
        best_encoder(tmp_path,teacher,parent)


def test_encoder_swap_updates_only_frozen_bar_weights():
    model = torch.nn.ModuleDict({name:torch.nn.Linear(2,2)
                                for name in ("stem","blocks","readout","decoder")})
    decoder = model["decoder"].weight.detach().clone()
    weights = {name:torch.zeros_like(value) for name,value in model.named_parameters()
               if not name.startswith("decoder.")}
    apply_encoder(model,weights)
    assert torch.equal(model["decoder"].weight,decoder)
    for name, value in model.named_parameters():
        assert not value.requires_grad
        if name in weights:
            assert torch.equal(value,weights[name])
