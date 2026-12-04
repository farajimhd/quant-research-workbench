import json

import torch

from .repair_validation import read, repair_run, shared
from .run_train import scalar_metrics


def test_nested_legacy_diagnostic_cannot_override_validation_loss():
    report = {"loss":.05,"metrics":{"loss":.2,"close_mae":.1}}
    assert scalar_metrics(report,"validation/") == {"validation/loss":.05,"validation/close_mae":.1}


def test_repair_rebases_scores_and_preserves_checkpoint_state(tmp_path):
    contract = {"id":"unchanged"}
    for number, legacy, price in ((1,.25,.10),(2,.35,.16)):
        report = dict(step=number*100,loss=legacy,price_loss=price,activity_loss=.02,
                      coordinate_loss=.1,data_pass=number,metrics={"loss":legacy})
        shared.write_json(tmp_path/f"validation-pass-{number}.json",report)
    for name,number in (("best",1),("last",2)):
        shared.save_checkpoint(tmp_path/f"checkpoint_{name}.pt", {
            "step":number*100,"cursor":[number,0,0,0],"best":.25,"contract":contract,
            "model":{"state":torch.tensor([number])},
            "optimizer":{"state":{0:{"step":torch.tensor(number*100)}}},
        })
    row = {"step":100,"validation/loss":.25,"validation/price_loss":.1,
           "validation/activity_loss":.02,"validation/coordinate_loss":.1}
    journal = tmp_path/"metrics.jsonl"
    journal.write_text(json.dumps(row)+"\n")
    result = repair_run(tmp_path,contract)
    assert result["winner_step"] == 100
    score = .5*(.1+.02)+.1*.1
    fixed = read(tmp_path/"validation-pass-1.json")
    assert fixed["loss"] == fixed["objective_loss"] == score
    assert fixed["legacy_reconstruction_loss"] == .25
    backup = tmp_path/"validation-objective-repair"
    assert read(backup/"validation-pass-1.json")["loss"] == .25
    for name,step in (("best",100),("last",200)):
        state = shared.load_checkpoint(tmp_path/f"checkpoint_{name}.pt",contract)
        assert state["step"] == state["optimizer"]["state"][0]["step"].item() == step
        assert state["best"] == score
    assert json.loads(journal.read_text().splitlines()[-1])["validation/loss"] == score
    assert repair_run(tmp_path,contract) == result
