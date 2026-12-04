import json
from hashlib import sha256

import pytest

from store import Store


def test_forecast_block_contains_all_sides_and_keeps_origin_targets(tmp_path):
    import numpy as np

    from candles import FRAMES, chart, load_forecast_paths

    session = "sessions/01/" + "01" * 12 + "/2026-07-28.npz"
    file = tmp_path / session
    file.parent.mkdir(parents=True)
    pool = np.zeros(80, dtype=[("end_us", "<i8"), ("values", "<f4", 18), ("valid", "u1", 18)])
    pool["end_us"] = np.arange(80) * 1_000_000
    pool["values"][:] = np.repeat([100, 99, 101], 6)
    pool["valid"][:] = 1
    pool["valid"][66, 9] = 0  # A missing bid close must stay missing.
    np.savez(file, clocks=pool["end_us"][64:66], endpoints=np.repeat([[64], [65]], len(FRAMES), axis=1),
             **{f"pool{frame}": pool for frame in range(len(FRAMES))},
             **{f"target{frame}": np.arange(1, width+1) + np.array([[64], [65]])
                for frame, (_, width) in enumerate(FRAMES)})
    saved = dict(session=session, sha=sha256(file.read_bytes()).hexdigest(),
                 origin_us=64_000_000, ohlc=[[100] * 4] * sum(width for _, width in FRAMES))

    block = chart(tmp_path, saved, "1s", block=True)
    assert block["timeframe"] == "1s"
    assert block["origin_count"] == 2
    assert all(len(block[side]) == 80 for side in ("trade", "bid", "ask"))
    assert block["bid"][66]["ohlc"] == [99., 99., 99., None]
    assert block["ask"][66]["ohlc"] == [101.] * 4
    for offset in (0, 1):
        origin = 64 + offset
        saved["origin_us"] = origin * 1_000_000
        path = chart(tmp_path, saved, "1s", include_context=False)
        assert "context" not in path
        assert path["input_end"] == origin
        assert path["outcomes"][0]["actual"] == block["trade"][origin+1]

    saved["origin_us"] = 65_000_000
    legacy_bid = chart(tmp_path, saved, "1s", side="bid")
    assert not legacy_bid["prediction_saved"]
    assert legacy_bid["outcomes"][1]["predicted"] == [None] * 4

    archive = tmp_path / "forecast-paths-development.npz"
    predictions = np.broadcast_to([[100] * 4, [98] * 4, [102] * 4],
                                  (3, len(saved["ohlc"]), 3, 4)).astype(np.float64)
    predictions[0, 1, 2, 0] = np.nan
    np.savez_compressed(archive, step=np.int64(17), ids=["origin", "previous", "other"],
                        sessions=[session, session, session.replace("07-28", "07-29")],
                        sha=[saved["sha"]] * 3, origins=[65_000_000, 64_000_000, 65_000_000],
                        ohlc=predictions)
    stat = archive.stat()
    step, paths = load_forecast_paths(archive, stat.st_mtime_ns, stat.st_size)
    assert step == 17
    bid = chart(tmp_path, paths["origin"], "1s", side="bid")
    ask = chart(tmp_path, paths["origin"], "1s", side="ask")
    assert bid["prediction_saved"] and ask["prediction_saved"]
    assert bid["outcomes"][0]["close_error"] is None  # Source bid close is masked.
    assert bid["outcomes"][1]["close_error"] == -1
    assert ask["outcomes"][1]["predicted"] == [None, 102., 102., 102.]
    assert ask["outcomes"][1]["close_error"] == 1

    frame_paths = chart(tmp_path, paths["origin"], "all", include_context=False, side="trade")
    frame_blocks = chart(tmp_path, paths["origin"], "all", block=True)
    for name, width in FRAMES:
        assert frame_paths[name] == chart(tmp_path, paths["origin"], name, include_context=False)
        assert frame_paths[name]["origin"] == 65
        assert len(frame_paths[name]["outcomes"]) == width
        assert frame_blocks[name] == chart(tmp_path, paths["origin"], name, block=True)

    certificate = tmp_path / "certificate.json"
    certificate.write_text('{"hash":"certified"}')
    run = tmp_path / "experiment"
    run.mkdir()
    archive.rename(run / archive.name)
    (run / "manifest.json").write_text(json.dumps({"arguments":{"unique_release":str(certificate)},
                                                  "execution_model":{"data":{"hash":"certified"}}}))
    (run / "experiment.json").write_text("{}")
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    bundle = store.forecast_path(identity, "development", 17, "origin", "all", block=True,
                                 linked_origins=("origin", "previous"))
    assert bundle["frames"] == frame_blocks
    assert bundle["paths"]["origin"]["bid"]["1s"]["outcomes"] == bid["outcomes"]
    assert bundle["paths"]["previous"]["trade"]["1s"]["origin"] == 64
    with pytest.raises(ValueError, match="same certified block"):
        store.forecast_path(identity, "development", 17, "origin", "all", block=True,
                            linked_origins=("other",))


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


def test_training_distribution_is_bound_to_run_data_release(tmp_path):
    folder = tmp_path / "example"
    folder.mkdir()
    (folder / "experiment.json").write_text("{}")
    (folder / "manifest.json").write_text(json.dumps({
        "model": {"data": {"hash": "parent"}},
        "execution_model": {"data": {"hash": "active"}},
    }))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    run = store.summaries()[0]["id"]
    assert store.training_distribution(run) == {"available": False}
    artifact = folder / "training-target-distribution-v2.json"
    census = dict(release="active", data_pass=1, origins=5_119_594_040,
                  grouping=dict(version=2, slots=["1s/h01"], price_edges=[1], move_edges_bps=[1]),
                  counts=[[[0, 1, 0, 1, 0], [0, 0, 5_119_594_038, 0, 0]]])
    artifact.write_text(json.dumps(census))
    assert store.training_distribution(run)["counts"] == census["counts"]
    artifact.write_text(json.dumps({**census, "release": "stale-parent"}))
    with pytest.raises(ValueError, match="data release"):
        store.training_distribution(run)
    artifact.write_text(json.dumps({**census, "origins": 1}))
    with pytest.raises(ValueError, match="counts"):
        store.training_distribution(run)


def test_training_activity_matches_metrics_on_the_same_step(tmp_path):
    folder = tmp_path / "example"
    folder.mkdir()
    (folder / "experiment.json").write_text("{}")
    (folder / "metrics.jsonl").write_text("\n".join(map(json.dumps, [
        {"step": 1, "train/loss": 4, "train/origins_per_second": 200, "train/origins": 2000},
        {"step": 2, "train/loss": 3, "train/learning_rate": 1e-5, "train/origins": 4000},
        {"step": 3, "train/origins_per_second": 300},
    ])) + "\n")
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    assert store.training_activity(store.summaries()[0]["id"]) == [
        (2, 3., None, 1e-5, 4000.), (1, 4., 200., None, 2000.),
    ]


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


def test_ticker_page_exposes_saved_horizons_even_when_current_filters_match_no_rows(tmp_path):
    run = tmp_path / "example"
    run.mkdir()
    (run / "experiment.json").write_text("{}")
    (run / "ticker-metrics-development.json").write_text(json.dumps({
        "step": 7, "scope": "development", "rows": [
            {"ticker": "ABC", "horizon": "1s/h01", "count": 3, "instrument_key": None},
            {"ticker": "XYZ", "horizon": "daily/h01", "count": 2, "price_band": 1, "move_bin": 2},
            {"ticker": "ABC", "horizon": "1s/h01", "count": 100, "step": 6},
        ]}))
    store = Store(tmp_path / "index.sqlite", (tmp_path,))
    store.refresh()
    identity = store.summaries()[0]["id"]
    page = store.ticker_page(identity, page=1, size=25, sort="count", descending=True,
                             filters={"ticker": "ZZZ"}, scope="development", step=7, horizon="1s/h01")
    assert page["horizons"] == ["1s/h01", "daily/h01"]
    assert page["total"] == 0
    page = store.ticker_page(identity, page=1, size=25, sort="count", descending=True,
                             filters={}, scope="development", step=7, horizon="daily/h01", price=1, move=2)
    assert page["total"] == 1
    assert page["rows"][0]["ticker"] == "XYZ"
    assert page["horizons"] == ["1s/h01", "daily/h01"]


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
