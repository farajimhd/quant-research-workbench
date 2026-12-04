# Phase 2 frozen physical-bar cache trial

## Bounded target transform comparison

Run `python -B -m research.bar_gpt.phase2_v6.run_relative_trials --parent <stopped-consistency-run> --output <new-runtime> --source-revision <snapshot-commit> --updates 1200 --shape`.
The absolute, raw ratio, log ratio, transformed ratio, and combined arms reuse
one parent checkpoint, mixed-session cursor, and pass learning rate. Every arm
starts fresh AdamW moments. Only repurposed output rows start at zero moves.
The optional shape trials reuse the selected level transforms for both shape
ablations. Checkpoints, manifests, and reports are local.

Anchors are the last completed input candle for each timeframe. Valid targets
retain their original masks and decoded raw-unit metrics. Missing anchor
coordinates fall back to fixed training calibration. Transformed ratios use a
difference when the absolute anchor coordinate is below 0.05. Raw ratios use
a smooth positive multiplier. Fixed normalization units are 0.01 for price
level, 0.001 for candle shape, and 1 for activity.

Each arm validates at start, halfway, and at its matched update limit. The
campaign comparison records speed, price-band errors, directional accuracy,
spread and activity errors, cross-timeframe disagreement, and anchor coverage.

For a fresh full run use `run_eligible --relative-targets --parent <stopped-v6> --eligibility <sealed-index> --output <new-run> --source-revision <commit>`.
The selected combination uses raw price ratios and transformed coordinate
ratios for activity. It retains the V6 shape, loss weights, masks, frozen
teacher, and certified input population. Only repurposed output rows start at
zero moves. Optimizer, pass count, and data cursor start fresh. The cosine rate
changes once per pass, from 1e-6 on pass 1 to 1e-5 on pass 20. Forecast evidence
and ordinary price metrics use the decoded absolute values. Pass
`--profile-sessions 32 --compare-loaders 8:2 12:3 8:3 8:2` in a separate
runtime for a matched profile. Continue the same full run with `--resume`.

## Aligned cross-timeframe objective

Fork a stopped eligible mixed-session run into a new directory using
`run_eligible --parent <stopped-run> --eligibility <sealed-index> --output <new-run> --source-revision <commit> --consistency-weight 0.05`.
This retains the optimizer, learning-rate schedule, RNG, and exact traversal
cursor. Resume the fork with the usual `--resume` command. Add
`--profile-sessions 12` and use a separate output to compare the old and new
loss on the same prefix and audit the stored holdout rollups.

The source interval ends must prove that ten 1s candles tile a 10s target or
six 10s candles tile a 1m target. The auxiliary term requires all trade OHLC
masks and uses a robust log-price loss with a 10 log-bps transition. It compares
the rollup to the direct forecast and to the coarse source candle, weighting
the two comparisons equally. The original heads and objective stay in place.
Local metrics include eligible coverage, forecast disagreement, coarse
target error for the rollup, and source-to-source rollup error.

The bounded launcher reads the stopped Phase 2 parent and restores its certified session cursor, order, FP32 settings, frozen V29 decoder, six loss weights, and AdamW schedule. The control keeps full V29. The candidate uses V29's frozen per-bar stem, blocks and readout once per physical pool row. Absolute clocks and same-pool predecessor gaps remain causal. Relative window position is omitted from the bar encoder and supplied by the ordered 2,048-input temporal projection. Only the 64D summaries are shared within an optimizer update. The new GELU and residual MLP feed the previous cross-timeframe network and decoder.

The default comparison inherits all shared forecast weights and AdamW moments. Use `--fresh` on both arms to compare early learning with fresh forecast weights at the same data cursor and learning rate. Profile outputs and W&B metrics are isolated from the parent. All checkpoints stay local. The launcher writes before/after development metrics and bounded training throughput, with no automatic full run.

From the immutable workstation snapshot run `python -B -m research.bar_gpt.phase2_v6.profile --arm bar-cache --parent <stopped-run> --output <new-runtime> --source-revision <snapshot-commit> --sessions 1536 --eval-sessions 256`. Repeat with `--arm v29` and a new output path. CUDA gradient parity is tested by running `test_cache.py` on a CUDA machine.

## Full training

Use `python -B -m research.bar_gpt.phase2_v6.run_train --output <new-runtime> --source-revision <full-commit> --transfer-profile <transfer-cache-profile>`. The launcher replays the profiled transfer, verifies the development metrics, then starts twenty complete passes from the recovered weights and AdamW moments. The step, traversal and pass-local cosine schedule start at the first origin of pass one. For recovery use the same output and revision with `--resume` in place of `--transfer-profile`. Rolling checkpoints contain model, optimizer, RNG, cursor and scheduler position. The V5 forecast panel supports the V6 run directory.

## Laptop handoff

Stop the workstation writer and verify its final checkpoint proof before copying the run.
Keep the run manifest, checkpoint and proof, W&B identity, metric journal and validation
reports together. Copy the teacher checkpoint and proof, calibration and sealed unique
release under their original relative paths in `C:/TradingML/runtimes`.

From a hash-verified deployment snapshot on ROG835, continue with

```powershell
python -B -u -m research.bar_gpt.phase2_v6.run_train --output C:/TradingML/runtimes/bar_gpt/phase2-v6-bar-cache-full20-01 --source-revision <deployed-commit> --resume --laptop-resume
```

The laptop profile rebinds the data and W&B writer paths. It checks the original
teacher, release, optimizer and traversal contract before the first update. It
requires at least 24 GiB available RAM, 40 GiB free runtime disk and 16 GiB free
GPU memory. Local W&B credentials are required to continue the existing run.

The V2 validation breakdowns use signed basis points through ±5,000 bps,
signed dollar moves, and eight starting-price bands. The legacy headline
metrics still use their original definitions. The full-training distribution
for the new bands is counted once during the first complete pass after
migration and saved beside the original distribution. A stop mid-pass
preserves committed census counts with the training cursor.

## Offline origin eligibility

From an immutable source snapshot, build the companion index with:

```powershell
python -B -u -m research.bar_gpt.phase2_v6.input_eligibility --release C:/TradingML/runtimes/bar_gpt/phase2-unique-release-01/certificate.json --output C:/TradingML/runtimes/bar_gpt/phase2-unique-release-01/eligibility-v1 --source-revision <commit> --workers 16
```

The index stores exactly one packed input-eligibility bit per original forecast
origin. The latest completed bar is required in all five timeframes, and the
minimum usable-bar counts are 64, 64, 56, 48 and 32. An observed out-of-range
price rejects that bar from the context count, and a source-valid trade close
is required. The script only reads context data and preserves the original
session files and target indices. Use `--pilot N` with a separate output
directory for a measured sample without a production seal.

`progress.json` reports elapsed time, scanned sessions, accepted origins and ETA.
A STOP marker in the index directory requests a stop at the next committed
packet. Run the same command to resume after the marker is cleared. The finished
certificate binds the policy, parent release, output catalog hash and totals.
For each timeframe, `latest_N` counts rejected latest bars or missing complete
contexts. `history_N` counts origins that have a usable latest bar but fall short
on history. Rejection counts may overlap across timeframes.

`EligibilityIndex.read` returns bits in original candidate order. The eligible
loader combines these bits with the original candidate-to-example check and
leaves all bar pools and stored target mappings in place. It skips the SQL mask
lookup for entirely eligible sessions.

## Locally reported eligible run

```powershell
python -B -u -m research.bar_gpt.phase2_v6.run_eligible --parent <verified-stopped-v6-run> --eligibility <sealed-eligibility-directory> --output <new-C-TradingML-runtime> --source-revision <deployed-commit> --workers 8 --session-lanes 2
```

The first launch reads only the parent model weights. The original frozen
teacher, forecast head and objective stay in place. AdamW and the batch
traversal start at zero, and the holdout and fixed training sample use the same
eligibility filter as training. Each full pass reshuffles the eligible
sessions. The learning rate holds constant within each pass and decays across
twenty passes from 1e-5 to 1e-6. Source-valid targets beyond the input-domain
limits continue to contribute to supervision.

Use the same output directory and replace `--parent` and `--eligibility` with
`--resume` to restore the complete new run state. Keep the STOP marker for the
original parent. Metrics, eligibility coverage, sampled forecasts and run
status are local Experiment Review artifacts. W&B is disabled.

An isolated output with `--profile-sessions 1024` benchmarks loader workers and
CUDA session lanes on one shuffled prefix from the same initial checkpoint. It
reports throughput and peak memory, and admits a setting only when its
optimizer/model state and held-out evaluation match the baseline.

### Mixed optimizer batches

`--mixed-sessions 4` or `--mixed-sessions 8` enables an independently
identified sampler. Groups draw from separate locality blocks of the shuffled
pass. The sampler preserves every eligible origin and the distribution of
optimizer-batch sizes. Each group's origins are shuffled across those batches.
The bank includes the full physical pools, resets predecessor gaps at each
original pool boundary, and remaps context and target offsets within each source
session. Validation and the fixed training sample use the same ungrouped loader.

Use a new run directory to warm-start from a stopped eligible or original V6
parent. For a matched profile, pass `--profile-sessions 1024 --compare-mixed
1:12:3 8:12:3 4:12:3 1:12:3`. Entries mean sessions per group, CPU workers,
and CUDA preparation lanes. Both controls and candidates visit the same source
prefix with the same update count. Reports include batch-loss variance,
training throughput and matched held-out metrics.

Run the timeframe-scale comparison on a stopped anchored-ratio run:

```powershell
$env:PYTHONDONTWRITEBYTECODE = '1'
python -B -m research.bar_gpt.phase2_v6.run_timeframe_trials --parent <run> --output <trial-runtime> --source-revision <commit>
```

Both arms restore the same model, AdamW, RNG and traversal cursor. The trial
fits scales from nonzero close moves in a seeded training-only sample. It
multiplies the inherited log-price factor by the square root of the 1s-to-frame
median move ratio, bounded to [0.05, 1]. The other loss terms stay fixed.
Both arms are evaluated against the same unscaled development objective and
last-close baseline. The calibration manifest and comparison are written under
the trial runtime.

Add `--close-ablation` to compare the inherited objective, causal midpoint
anchoring and quote inputs, isolated first-trade-close supervision, and their
combination. The midpoint projection starts at zero. All inherited weights,
AdamW moments, RNG and the traversal cursor come from the same checkpoint.
Only the first 1s trade-close reference changes in the midpoint arms. The
separation arms preserve decoded OHLC values and block geometry gradients
from that close. Reports compare native MAE to midpoint with last-close
fallback and split exact one-second targets from later observed candles.

Promote the completed combined arm into a distinct full-data run with
`run_eligible --promote-midpoint-trial <trial-runtime> --output <new-run>
--source-revision <commit>`. The launcher verifies the stopped parent,
the matched comparison, and the selected checkpoint. It preserves the trial
optimizer and cursor, the original full-data schedule, and the original run's
STOP marker. Subsequent engineering resumes use the new run's `--resume`
entry point.
## Fine-tune the forecaster with the frozen Phase 0 V8 encoder

Use `run_eligible --parent <stopped-midpoint-v6> --bar-encoder-run
<completed-phase0-v8> --output <new-laptop-run> --source-revision
<deployed-revision>` from the verified snapshot. The output belongs under
`D:/TradingML/runtimes`. Place the deployment proof beside the output
directory as required by the laptop preflight.

The launcher checks all full Phase 0 validation reports and verifies
that the best-loss report is backed by `checkpoint_best.pt`. The manifest
binds the resulting checkpoint's hash, step, pass and validation loss.
It loads only the per-bar weights into the original V29 teacher, freezes
the teacher, and initializes the new forecast run from V6's trained weights.
The new optimizer runs for 20 passes with a pass-wise cosine schedule from
`1e-5` to `1e-6`. The data, cached bar path, forecast targets and losses
are inherited from the midpoint V6 parent. Resume with the original output
directory, effective source revision and `--resume`.

Add `--profile-sessions 512` and a separate output to replay the inherited
batch at both ends of the timing run and compare half and double batches plus
12 loader workers. Profiles use the same training origins and full validation
split, with validation batch size held fixed. Adopt the completed profile
with `--batch-profile <profile-output>/batch-profile.json`. The launcher
binds the forecast parent, frozen encoder, dataset and selected configuration.
