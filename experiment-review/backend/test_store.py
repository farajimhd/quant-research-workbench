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


def test_scoped_detail_never_uses_a_different_checkpoint_or_combines_buckets(tmp_path):
    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text("{}")
    evidence = run / "ticker-metrics-development.json"
    evidence.write_text(json.dumps({"step":7, "scope":"development", "rows":[
        {"ticker":"A", "horizon":"1s/h01", "count":4},
        {"ticker":"A", "horizon":"1s/h01", "count":2, "price_band":1, "move_bin":2},
        {"ticker":"A", "horizon":"1m/h01", "count":3},
    ]}))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    def detail(**filters):
        return store.detail(identity, "tickers", horizon="1s/h01", **filters)

    assert [row["count"] for row in detail(scope="development", step=7)["rows"]] == [4]
    assert [row["count"] for row in detail(scope="development", step=7, price=1, move=2)["rows"]] == [2]
    assert not detail(scope="development", step=6)["available"]
    assert not detail(scope="validation", step=7)["available"]
    assert detail(scope="development", step=7, price=0, move=2)["available"]
    assert not detail(scope="development", step=7, price=0, move=2)["rows"]


def test_ticker_pagination_sorts_and_filters_before_slicing(tmp_path):
    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text("{}")
    rows = [{"ticker":f"T{i:05d}", "count":i, "mae":i/10, "horizon":"1s/h01"} for i in range(20011)]
    (run / "ticker-metrics.json").write_text(json.dumps({"rows":rows}))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    page = store.ticker_page(identity, page=2, size=3, sort="mae", descending=True,
                             filters={"count":">= 20000", "ticker":"T2", "horizon":"1S/"})
    assert page["total"] == 11
    assert [row["count"] for row in page["rows"]] == [20007, 20006, 20005]


def test_progress_uses_current_validation_cycle(tmp_path):
    import time

    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text("{}")
    (run / "manifest.json").write_text(json.dumps({"arguments":{"validation_every":10},"model":{
        "data":{"split_counts":[{"split":1,"sessions":4,"eligible":100}]}}}))
    (run / "validation-final.json").write_text(json.dumps({"data_pass":1,"step":10,"origins_per_second":25}))
    progress = {"state":"running","stage":"training","epoch":2,"epochs":5,"step":14,
                "updated":time.time(),"pass_origins_total":1000,"pass_origins_done":400,
                "windows_per_second":50,"validation_sessions":4,"validation_done":100}
    path = run / "progress.json"
    path.write_text(json.dumps(progress))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    initial = store.status(identity)
    assert initial["overall"] == pytest.approx(.28)
    assert (initial["completed_epochs"], initial["pass_index"], initial["epochs"]) == (1, 2, 5)
    assert initial["pass_eta"] == 12
    assert initial["run_eta"] == 72
    assert initial["next_step"] == 20
    assert initial["eval_eta"] == 4
    assert initial["validation_state"] == "pending"

    progress["stage"] = "full validation"
    path.write_text(json.dumps(progress))
    assert store.status(identity)["validation_done"] is None
    progress.update(validation_sessions=2, validation_done=50)
    path.write_text(json.dumps(progress))
    assert store.status(identity)["validation_done"] == 2

    progress["updated"] -= 60
    path.write_text(json.dumps(progress))
    assert store.status(identity)["pass_eta"] is None

    progress.update(pass_origins_done=1000)
    path.write_text(json.dumps(progress))
    assert store.status(identity)["completed_epochs"] == 2

    progress.update(state="complete", epoch=5)
    path.write_text(json.dumps(progress))
    assert store.status(identity)["completed_epochs"] == 5
