"""Read only the certified session needed by a saved BarGPT forecast."""
import hashlib
import io
from functools import lru_cache
import re
from zipfile import BadZipFile, ZipFile


FRAMES = (("1s", 10), ("10s", 6), ("1m", 1), ("1h", 1), ("daily", 1))
SESSION = re.compile(r"sessions/[a-f0-9]{2}/[a-f0-9]{24}/[0-9-]{10}\.npz")
SIDE_OFFSETS = {"trade": 0, "bid": 6, "ask": 12}


@lru_cache(maxsize=3)
def load_forecast_paths(path, stamp, size):
    import numpy as np

    members = {"step", "ids", "sessions", "sha", "origins", "ohlc"}
    try:
        if size > 32 * 1024**2:
            raise ValueError("Forecast archive exceeds its read limit")
        with path.open("rb") as stream, ZipFile(stream) as archive:
            entries = archive.infolist()
            if (len(entries) != len(members) or {entry.filename for entry in entries} != {f"{key}.npy" for key in members}
                    or sum(entry.file_size for entry in entries) > 64 * 1024**2):
                raise ValueError("Invalid forecast archive members or size")
            stream.seek(0)
            with np.load(stream, allow_pickle=False) as arrays:
                step = arrays["step"]
                ids, sessions, hashes, origins = (arrays[name] for name in ("ids", "sessions", "sha", "origins"))
                ohlc = arrays["ohlc"]
    except (BadZipFile, EOFError) as error:
        raise ValueError("Invalid compressed forecast archive") from error
    n = ids.size
    if (step.shape != () or step.dtype.kind not in "iu"
            or any(array.shape != (n,) for array in (ids, sessions, hashes, origins))
            or any(array.dtype.kind != "U" for array in (ids, sessions, hashes)) or origins.dtype.kind not in "iu"
            or ohlc.shape != (n, sum(width for _, width in FRAMES), 3, 4) or ohlc.dtype.kind != "f"
            or len(set(ids)) != n):
        raise ValueError("Invalid compressed forecast shapes or identifiers")
    paths = {str(key): dict(session=str(session), sha=str(sha), origin_us=int(origin), ohlc=ohlc[index])
             for index, (key, session, sha, origin) in enumerate(zip(ids, sessions, hashes, origins))}
    return int(step), paths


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


def chart(release, saved, timeframe, *, block=False, include_context=True, side="trade"):
    import numpy as np

    if side not in SIDE_OFFSETS:
        raise ValueError("Unknown candle type")
    session_path = saved["session"]
    if not SESSION.fullmatch(session_path):
        raise ValueError("Invalid certified session identity")
    path = (release / session_path).resolve()
    if not path.is_relative_to(release):
        raise ValueError("Certified session escapes its release")
    if timeframe != "all" and timeframe not in dict(FRAMES):
        raise ValueError("Unknown forecast timeframe")
    data = load_session(path, saved["sha"], path.stat().st_mtime_ns)
    origin = saved["origin_us"]
    row = int(np.searchsorted(data["clocks"], origin))
    if row >= len(data["clocks"]) or data["clocks"][row] != origin:
        raise ValueError("Forecast origin missing from certified session")
    def bar(record, offset=0):
        prices = record["values"][offset:offset+4]
        valid = record["valid"][offset:offset+4] & np.isfinite(prices)
        values = [float(price) if ok else None for price, ok in zip(prices, valid)]
        quantity = record["values"][offset+4]
        volume = float(quantity) if record["valid"][offset+4] and np.isfinite(quantity) else None
        return dict(time=int(record["end_us"])/1e6, ohlc=values, volume=volume)

    def frame_data(frame, name):
        pool = data[f"pool{frame}"]
        end = int(data["endpoints"][row, frame])
        if end < 63 or int(pool[end]["end_us"]) > origin:
            raise ValueError("Forecast context is not causal")
        if block:
            return dict(timeframe=name, origin_count=len(data["clocks"]),
                        **{kind: [bar(record, offset) for record in pool]
                           for kind, offset in SIDE_OFFSETS.items()})

        offset = sum(width for _, width in FRAMES[:frame])
        history = saved["ohlc"]
        side_index = SIDE_OFFSETS[side] // 6
        packed = isinstance(history, np.ndarray)
        prediction_saved = packed or side == "trade"
        outcome = []
        for horizon, target in enumerate(data[f"target{frame}"][row], 1):
            slot = offset+horizon-1
            if packed:
                predicted = [float(value) if np.isfinite(value) else None for value in history[slot, side_index]]
            else:
                predicted = history[slot] if prediction_saved else [None] * 4
            actual = bar(pool[target], SIDE_OFFSETS[side]) if target >= 0 else None
            if actual and actual["time"] * 1e6 <= origin:
                raise ValueError("Forecast target does not follow its origin")
            error = (predicted[3] - actual["ohlc"][3] if actual and predicted[3] is not None
                     and actual["ohlc"][3] is not None else None)
            outcome.append(dict(horizon=horizon, actual=actual, predicted=predicted, close_error=error))
        result = dict(origin=origin/1e6, input_end=int(pool[end]["end_us"])/1e6, outcomes=outcome,
                      prediction_saved=prediction_saved)
        if include_context:
            result["context"] = [bar(record, SIDE_OFFSETS[side]) for record in pool[end-63:end+1]]
        return result

    if timeframe == "all":
        return {name: frame_data(frame, name) for frame, (name, _) in enumerate(FRAMES)}
    frame = next(index for index, (name, _) in enumerate(FRAMES) if name == timeframe)
    return frame_data(frame, timeframe)
