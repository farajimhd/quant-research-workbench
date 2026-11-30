"""Check the offline gate against causal windows and exact source identities."""
import hashlib

import numpy as np
import polars as pl
import pytest

from ..phase2_v5.unique_data import POOL_KEYS, VERSION
from ..phase2_v5.schedule import cosine_by_pass
from ..v5.phase2_ar_shards.contract import BAR
from ..v5.shards.contract import digest, file_hash, write_json
from .input_eligibility import EligibilityIndex, build, check_frame, usable_bars
from .eligible_data import load_eligible_release


def bars(n):
    result = np.zeros(n, dtype=BAR)
    result["end_us"] = np.arange(1000, 1000+n)
    result["values"][:, :4] = 1.
    result["valid"][:, :4] = 1
    return result


def test_thresholds_latest_bar_and_source_validity():
    pool = bars(66)
    pool["values"][:2, :4] = [0.05, 100000, 0.05, 100000]
    pool["valid"][2, 9] = 1
    pool["values"][2, 9] = .04
    pool["valid"][65, 3] = 0
    assert usable_bars(pool).tolist() == [True, True, False, *([True]*62), False]
    ends = np.array([62, 63, 64, 65])
    latest, enough = check_frame(pool, ends, pool["end_us"][ends], 63)
    assert latest.tolist() == [False, True, True, False]
    assert enough.tolist() == [False, True, True, False]
    with pytest.raises(ValueError, match="future candle"):
        check_frame(pool, np.array([63]), pool["end_us"][[62]], 64)


def test_sealed_sidecar_preserves_source_and_round_trips_original_origins(tmp_path):
    source = tmp_path / "source"
    name = "sessions/aa/" + "a"*24 + "/2025-01-02.npz"
    path = source / name
    path.parent.mkdir(parents=True)
    pools = [bars(66) for _ in POOL_KEYS]
    # The first 1m history hits its threshold exactly. One 1s bar is bad,
    # so gradually moving the first 1s window past it changes only eligibility.
    pools[2]["values"][:8, :4] = .01
    pools[0]["values"][0, :4] = .01
    targets = [np.array([[64], [65], [-1]], dtype=np.int32) for _ in POOL_KEYS]
    endpoints = np.tile(np.arange(63, 66, dtype=np.int32)[:, None], (1, len(POOL_KEYS)))
    np.savez(path, clocks=pools[0]["end_us"][63:], endpoints=endpoints,
             **dict(zip(POOL_KEYS, pools)), **{f"target{i}": arr for i, arr in enumerate(targets)})
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    catalog = source / "sessions.parquet"
    counts = dict(split=0, candidates=3, eligible=2, sessions=1)
    pl.DataFrame([dict(path=name, sha=sha, split=0, candidates=3, eligible=2)]).write_parquet(catalog)
    authority = dict(version=VERSION, pilot=0, catalog_sha256=file_hash(catalog), sessions=1,
                     split_counts=[counts], unique_origins=3)
    certificate = source / "certificate.json"
    write_json(certificate, dict(**authority, hash=digest(authority)))
    dest = tmp_path / "output"
    dest.mkdir()
    (dest/"STOP").touch()
    build(dest, certificate, "test", workers=2, chunk=4, pilot=0)
    assert not (dest/"certificate.json").exists()
    (dest/"STOP").unlink()
    build(dest, certificate, "test", workers=2, chunk=4, pilot=0)
    index = EligibilityIndex(dest, digest(authority))
    try:
        assert index.read(0, name, 3).tolist() == [False, True, True]
        with pytest.raises(ValueError, match="original session"):
            index.read(0, name, 2)
    finally:
        index.close()
    assert file_hash(path) == sha
    with np.load(path) as original:
        assert np.array_equal(original["target0"], targets[0])
    filtered, _, coverage = load_eligible_release(certificate,dest,locality=8)
    try:
        assert coverage[0]["input_accepted"] == 2
        assert coverage[0]["eligible"] == 1
        ordinal, row = next(filtered.order_for_pass(0).iter_load(0,0))
        _, session = filtered.load(ordinal,row)
        assert session.origins.tolist() == [1064]
        assert session.targets[0].tolist() == [[65]]
        assert len(session.pools[0]) == 66
        assert filtered.candidate_prefix(1, 0) == 1
        assert session.rejected_origins == 0
    finally:
        filtered.index.close()


def test_pass_schedule_has_twenty_strictly_decreasing_rates():
    rates = [cosine_by_pass(1e-5,1e-6,i,20) for i in range(20)]
    assert rates[0] == 1e-5
    assert rates[-1] == 1e-6
    assert all(a > b for a,b in zip(rates,rates[1:]))
