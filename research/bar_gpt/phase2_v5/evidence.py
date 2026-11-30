"""Bounded evaluation evidence. The optimizer never invokes these reducers."""
from datetime import datetime, timezone
import json
from zoneinfo import ZoneInfo

import numpy as np
import torch

from .model import HORIZONS
from .move_diagnostics import MOVE_LABELS_V2, PRICE_EDGES_V2, SLOT_NAMES
from ..v5.shards.contract import digest, publish_file, write_json

CELLS = (len(PRICE_EDGES_V2)+1) * len(MOVE_LABELS_V2)
NY = ZoneInfo("America/New_York")
STRIPES = 8


class Evidence:
    def __init__(self, units, device):
        self.paths = units.rows["path"]
        self.hashes = units.rows["sha"]
        self.slots = torch.arange(len(SLOT_NAMES), device=device)
        self.frames = [f for f,width in enumerate(HORIZONS) for _ in range(width)]
        self.subslots = [j for width in HORIZONS for j in range(width)]
        self.bundles = []

    def start(self):
        self.totals = torch.zeros((5, len(SLOT_NAMES), CELLS * STRIPES),
                                 dtype=torch.float64, device=self.slots.device)
        self.samples = []
        self.paths_sampled = []
        self.offset = 0

    def add(self, detail, n):
        predicted, actual, anchor, keep, group, fields, delta, ohlc = detail
        predicted, actual, anchor, keep, delta = (v[:n] for v in (predicted, actual, anchor, keep, delta))
        group = group[:, :n]
        # Reuse the existing report's bins and counters, including validity.
        # Striping avoids contention when many origins land in the same bin.
        row = torch.arange(n, device=group.device)
        index = group * STRIPES + row % STRIPES
        fields = fields[:5, :, :n]
        self.totals.scatter_add_(-1, index.expand_as(fields), fields)
        # Retain one worst error and the largest move in each direction per batch/horizon.
        selected = torch.stack([v.masked_fill(~keep,-torch.inf).argmax(0) for v in (fields[2].T, delta, -delta)])
        chosen = (selected, self.slots)
        self.samples.append(torch.stack((selected+self.offset, predicted[chosen], actual[chosen], anchor[chosen],
                                         keep[chosen], group.T[chosen])))
        # Fetch every forecast slot for the sampled origins, not every origin.
        self.paths_sampled.append(ohlc[selected])
        self.offset += n

    def finish(self, index, source):
        # Retain only clocks needed to join sampled rows to their target bars.
        clocks = [pool["end_us"].copy() for pool in source.pools]
        totals = self.totals.view(5, len(SLOT_NAMES), CELLS, STRIPES).sum(-1)
        self.bundles.append((index, source.origins, source.targets, clocks, totals, self.samples, self.paths_sampled))

    def publish(self, root, step, scope):
        if not self.bundles:
            return
        symbols = read_symbols(root / "ticker-symbols.json")
        totals = torch.stack([bundle[-3] for bundle in self.bundles]).cpu().numpy()
        sample_tensor = torch.cat([s for bundle in self.bundles for s in bundle[-2]],dim=1).cpu().numpy()
        paths_tensor = torch.cat([s for bundle in self.bundles for s in bundle[-1]],dim=0).cpu().numpy()
        grouped = {}
        forecasts = []
        paths = {}
        offset = 0
        for i, (index, origins, targets, clocks, _, samples, _) in enumerate(self.bundles):
            key = self.paths[index].split("/")[2]
            ticker = symbols.get(key,key)
            if key in grouped:
                grouped[key] += totals[i]
            else:
                grouped[key] = totals[i].copy()
            seen = set()
            for slot, horizon in enumerate(SLOT_NAMES):
                frame, subslot = self.frames[slot], self.subslots[slot]
                for take, (row, pred, actual, last, valid, cell) in enumerate(
                        sample_tensor[:,offset:offset+3*len(samples),slot].T, offset):
                    if not valid or (slot,int(row)) in seen:
                        continue
                    row = int(row)
                    seen.add((slot,row))
                    origin = int(origins[row])
                    identity = f"{key}-{origin}"
                    if identity not in paths:
                        paths[identity] = dict(session=self.paths[index], sha=self.hashes[index], origin_us=origin,
                                               ohlc=paths_tensor[take, slot])
                    target = int(clocks[frame][targets[frame][row,subslot]])
                    band, move = divmod(int(cell), len(MOVE_LABELS_V2))
                    forecasts.append(dict(ticker=ticker, instrument_key=key, horizon=horizon, price_band=band,
                                          move_bin=move, origin_at=clock(origin), target_at=clock(target),
                                          elapsed_seconds=(target-origin)/1e6, last_close=last, actual_close=actual,
                                          forecast_close=pred, abs_error=abs(pred-actual), path_id=identity))
            offset += 3*len(samples)
        tickers = []
        for key,cells in grouped.items():
            ticker = symbols.get(key,key)
            for slot,horizon in enumerate(SLOT_NAMES):
                values = cells[:,slot]
                record = ticker_row(ticker,key,horizon,values.sum(1))
                if record:
                    tickers.append(record)
                for cell in np.flatnonzero(values[0]):
                    band, move = divmod(int(cell),len(MOVE_LABELS_V2))
                    tickers.append(dict(ticker_row(ticker,key,horizon,values[:,cell]),price_band=band,move_bin=move))
        write_paths(root/f"forecast-paths-{scope}.npz", step, paths)
        for stem,rows in (("ticker-metrics",tickers),("forecast-examples",forecasts)):
            write_json(root/f"{stem}-{scope}.json",
                       dict(schema="bargpt-forecast-evidence-v1", step=step, scope=scope, rows=rows), compact=True)


def write_paths(path, step, paths):
    """Save one exact [horizon, trade/bid/ask, OHLC] array per sampled origin."""
    temporary = path.with_suffix(".npz.tmp")
    with temporary.open("wb") as stream:
        np.savez_compressed(
            stream, step=np.int64(step), ids=np.asarray(list(paths), dtype=np.str_),
            sessions=np.asarray([value["session"] for value in paths.values()], dtype=np.str_),
            sha=np.asarray([value["sha"] for value in paths.values()], dtype=np.str_),
            origins=np.asarray([value["origin_us"] for value in paths.values()], dtype=np.int64),
            ohlc=np.stack([value["ohlc"] for value in paths.values()]) if paths else
            np.empty((0, len(SLOT_NAMES), 3, 4), dtype=np.float64),
        )
    publish_file(temporary, path)


def read_symbols(path):
    """Only accept a label if it reproduces the certified session key."""
    if not path.is_file():
        return {}
    return {key: symbol for key, symbol in json.loads(path.read_text(encoding="utf-8")).items()
            if isinstance(symbol, str) and digest(symbol)[:24] == key}


def ticker_row(ticker, key, horizon, values):
    count, correct, error, base, signed = values
    if count:
        return dict(ticker=ticker,instrument_key=key,horizon=horizon,count=int(count),error_sum=error,
                    mae=error/count,baseline_mae=base/count,direction_pct=100*correct/count,signed_bias=signed/count)


def clock(us):
    return datetime.fromtimestamp(us/1e6,timezone.utc).astimezone(NY).isoformat(timespec="microseconds")
