"""Read only the certified session needed by a saved BarGPT forecast."""
import hashlib
import io
from functools import lru_cache
import re


FRAMES = (("1s", 10), ("10s", 6), ("1m", 1), ("1h", 1), ("daily", 1))
SESSION = re.compile(r"sessions/[a-f0-9]{2}/[a-f0-9]{24}/[0-9-]{10}\.npz")


@lru_cache(maxsize=8)
def load_session(path, sha, stamp):
    import numpy as np

    with path.open("rb") as stream:
        data = stream.read(32 * 1024**2 + 1)
    if len(data) > 32 * 1024**2 or hashlib.sha256(data).hexdigest() != sha:
        raise ValueError("Certified session hash or size differs")
    with np.load(io.BytesIO(data), allow_pickle=False) as session:
        return {key: session[key] for key in ("clocks", "endpoints", *(
            f"{prefix}{frame}" for frame in range(len(FRAMES)) for prefix in ("pool", "target")))}


def chart(release, saved, timeframe, *, block=False, include_context=True):
    import numpy as np

    session_path = saved["session"]
    if not SESSION.fullmatch(session_path):
        raise ValueError("Invalid certified session identity")
    path = (release / session_path).resolve()
    if not path.is_relative_to(release):
        raise ValueError("Certified session escapes its release")
    frame = next((index for index, (name, _) in enumerate(FRAMES) if name == timeframe), None)
    if frame is None:
        raise ValueError("Unknown forecast timeframe")
    data = load_session(path, saved["sha"], path.stat().st_mtime_ns)
    origin = saved["origin_us"]
    row = int(np.searchsorted(data["clocks"], origin))
    if row >= len(data["clocks"]) or data["clocks"][row] != origin:
        raise ValueError("Forecast origin missing from certified session")
    pool = data[f"pool{frame}"]
    end = int(data["endpoints"][row, frame])
    if end < 63 or int(pool[end]["end_us"]) > origin:
        raise ValueError("Forecast context is not causal")

    def bar(record, offset=0):
        prices = record["values"][offset:offset+4]
        valid = record["valid"][offset:offset+4] & np.isfinite(prices)
        values = [float(price) if ok else None for price, ok in zip(prices, valid)]
        quantity = record["values"][offset+4]
        volume = float(quantity) if record["valid"][offset+4] and np.isfinite(quantity) else None
        return dict(time=int(record["end_us"])/1e6, ohlc=values, volume=volume)

    if block:
        return dict(timeframe=timeframe, origin_count=len(data["clocks"]),
                    **{side: [bar(record, offset) for record in pool]
                       for side, offset in (("trade", 0), ("bid", 6), ("ask", 12))})

    offset = sum(width for _, width in FRAMES[:frame])
    outcome = []
    for horizon, target in enumerate(data[f"target{frame}"][row], 1):
        predicted = saved["ohlc"][offset+horizon-1]
        actual = bar(pool[target]) if target >= 0 else None
        if actual and actual["time"] * 1e6 <= origin:
            raise ValueError("Forecast target does not follow its origin")
        error = (predicted[3] - actual["ohlc"][3] if actual and predicted[3] is not None
                 and actual["ohlc"][3] is not None else None)
        outcome.append(dict(horizon=horizon, actual=actual, predicted=predicted, close_error=error))
    result = dict(origin=origin/1e6, input_end=int(pool[end]["end_us"])/1e6, outcomes=outcome)
    if include_context:
        result["context"] = [bar(record) for record in pool[end-63:end+1]]
    return result
