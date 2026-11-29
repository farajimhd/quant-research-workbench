import json

import pytest

from store import Store


def test_incremental_journal_keeps_partial_record_and_replaces_step(tmp_path):
    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text('{"name":"Generic"}')
    log = run / "metrics.jsonl"
    log.write_bytes(b'{"step":1,"metrics":{"loss":3}}\n{"step":2,"loss":')
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    assert store.points(identity, "loss") == [(1, 3.)]
    with log.open("ab") as stream:
        stream.write(b'2}\n{"step":2,"loss":1}\ninvalid\n')
    store.refresh()
    assert store.points(identity, "loss") == [(1, 3.), (2, 1.)]
    assert store.recent(identity, "loss") == [(2, 1.), (1, 3.)]
    assert store.summaries()[0]["rejected"] == 1
    # A new journal at the same path starts a fresh index generation.
    rotated = run / "next.jsonl"
    rotated.write_text('{"step":5,"loss":6}\n')
    rotated.replace(log)
    store.refresh()
    assert store.points(identity, "loss") == [(5, 6.)]


def test_reports_and_optional_details_stay_in_run(tmp_path):
    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text("{}")
    (run / "evaluation-heldout.json").write_text('{"step":5,"scope":"audit","loss":0.9}')
    (run / "ticker-metrics.json").write_text(json.dumps({"rows": [{"ticker":"TEST","mae":0.1}]}))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    assert store.reports(identity)[0]["scope"] == "audit"
    assert store.report(identity, "evaluation-heldout.json")["loss"] == .9
    assert store.detail(identity, "tickers")["rows"][0]["ticker"] == "TEST"
    assert not store.detail(identity, "forecasts")["available"]
    with pytest.raises(KeyError):
        store.report(identity, "../evaluation-heldout.json")
