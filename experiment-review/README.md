# Experiment Review

A local React canvas and read-only Python API for experiment logs, curves,
evaluations, and saved forecast evidence. The service serves the built frontend
on the same loopback port as the API. It reads the artifact files directly and
uses a rebuildable SQLite index for the metric journal.

## Start and stop

Run from the repository root.

```powershell
.\scripts\start_workspace_services.ps1 -Profile ExperimentReview
.\scripts\stop_workspace_services.ps1 -Profile ExperimentReview -ListOnly
.\scripts\stop_workspace_services.ps1 -Profile ExperimentReview
```

Open `http://127.0.0.1:8789`. The profile defaults to the laptop's
`C:/TradingML/runtimes/bar_gpt`, `D:/TradingML/runtimes/bar_gpt`, and
`experiments` folders under each drive's TradingML runtime. Supply
`-ExperimentRoots` to index different run folders or their immediate parents.
The service profile starts only Experiment Review. QMD, ClickHouse, the original
app backend, and network access to the former workstation are unnecessary.

Use `-ExperimentReviewPort` to choose another port. Use
`-WorkspaceRuntimeRoot` to select an existing external runtime parent plus a
dedicated service directory. The default is
`D:/TradingML/runtimes/quant-research-workbench/experiment-review` on the laptop.
The frontend dependency install, build, SQLite index, and service log all live
there. The app reuses the workbench's window components, themes, and scale
settings through the managed frontend build.

## Artifact contract

Each configured root may be a run directory or a directory containing runs.
For a generic run, add a small `experiment.json` with `name`, `family`, and
optionally `revision`. BarGPT run manifests and progress files are recognized
directly. Useful artifacts include the following.

| File | Fields |
|---|---|
| `metrics.jsonl` | Complete newline-terminated JSON objects with integer `step` and numeric metric keys. A nested `metrics` object is also supported. The last value for a metric and step is authoritative. |
| `progress.json` | Optional `state`, `stage`, `step`, Unix-seconds `updated`, `epoch`, `epochs`, `pass_fraction`, and `windows_per_second`. |
| `evaluation-<name>.json` | Optional `scope`, `step`, `origins`, `sessions`, and numeric metrics. BarGPT's development, training sample, and validation files also work. |
| `ticker-metrics.json` | Optional `rows` with `ticker`, `count`, `mae`, `baseline_mae`, `direction_pct`, `signed_bias`, and `error_sum`. |
| `forecast-examples.json` | Optional `rows` with `ticker`, `origin_at`, `target_at`, `elapsed_seconds`, `last_close`, `actual_close`, `forecast_close`, and `abs_error`. |

Detail rows can also carry `step`, `scope`, `horizon`, `price_band`, and
`move_bin`. To participate in cross-tab filtering they must include the
zero-based price band and move bin from the corresponding report schema.
Phase 2 V6 retains the latest evidence per development, full-validation, and
training-sample scope using `ticker-metrics-<scope>.json` and
`forecast-examples-<scope>.json`. These files bind the entire document to the
matching report step. Ticker totals cover every eligible trade-close pair in
that evaluation. Forecast examples retain the largest errors and realized
moves per batch and horizon. Older aggregate-only reports have no individual
predictions. A verified `ticker-symbols.json` map can label the instrument
keys with their original symbols; unresolved keys remain searchable.

Ticker Explorer paginates, sorts, and applies column filters on the server
across the selected evaluation. Use a numeric comparison such as `>= 500`
for counts or a substring for symbol and horizon. Training refers to the
trainer's fixed training sample. Development and full validation reflect their
respective saved evaluations.

Phase 2 V6 writes `forecast-paths-<scope>.npz` with one compressed trade,
bid, and ask OHLC path per sampled origin. The binary array preserves the
model's numeric precision. Legacy JSON paths contain trade forecasts and can
still be opened. The chart loads observed session candles from the certified
local release and checks its payload hash. Block and origin controls choose
the candles and forecast overlay, and the view controls adjust the viewport.
Historical examples that saved close prices alone remain available in
Forecast Inspector.

Choose a run, select a metric, then click near a curve point or pick a saved
evaluation to open its report. The BarGPT breakdown supports the legacy and V2
move schemas. Click a heatmap cell to carry its bucket into the detail panels.
A reduced chart series preserves min/max points from each bucket to retain
spikes. The Logs and Provenance panel shows the most recent indexed points.

Phase 2 anchored-ratio runs publish `train/loss_base/<timeframe>` and matching
development and validation series. These are the weighted price, activity, and
coordinate terms, before the shared directional, structure, and consistency
penalties. In Evaluation Breakdown, **Timeframe diagnostics** shows those
values and separate down, flat, and up recall against last close. Both the
target and forecast are flat within ±1 basis point, inclusive. Exact-sign
direction remains available as a separate metric.

The experiment browser searches across the local catalog and filters by family
and status. Find a panel searches panel names, categories, and descriptions.
Run Progress opens above the canvas by default and can be restored from this
picker. It uses the run heartbeat, checkpoint proof and evaluation
reports to show coverage and timing. Runs publish optional pass coverage in
`pass_origins_done` and `pass_origins_total`, and optional full-validation
coverage in the manifest's `model.data.split_counts`.
