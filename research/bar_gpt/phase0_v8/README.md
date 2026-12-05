# Phase 0 V8

V8 initializes the 32-dimensional per-bar encoder from the same V29 handoff
used by Phase 2 V6. It updates the stem, residual blocks and embedding
projection. The calibrated decoder stays frozen and receives only the 32D
embedding. Each example contains one bar with V6's source-valid and causal
time features. The reconstruction objective covers all 18 fields, using
equal log-price and log-activity families and a coordinate loss of weight 0.1.

The loader reads the five independent bar pools from the certified Phase 2
release. It builds a disk-backed, restartable union by instrument, timeframe
and timestamp. Only byte-identical repeats are removed. Distinct published
adjustment bases or validity records at the same time are retained. It rejects
pre-2026 warm-up bars from the 2026 held-out split and draws training bars
from pre-2026 training sessions. The original Phase 0 validation has no
certified 2026 bars, so this run uses the Phase 2 holdout.

Preparation workers keep up to 64 MiB of accepted bar rows in memory per
instrument. Larger instruments use bounded chronological scratch partitions.
Both paths publish identical output parts and verify the source and output
hashes. Before the dataset is sealed, a verified preparation-only source
upgrade can reuse completed parts with `--resume --upgrade-preparation-from
<previous-revision>`. The original and effective revisions remain recorded.

Each pass visits every row in the sealed training union once. Shuffle order
is pinned by pass and block. AdamW keeps a fixed learning rate within a pass.
Loader workers pack each upcoming block into one pinned host buffer, and
training transfers the block and transforms its timeframes together. A
verified pipeline-only change can resume an existing optimizer and cursor
with `--resume --upgrade-training-from <previous-revision>` while retaining
the original training contract.
The ten cosine values include 1e-5 for pass 1 and 1e-6 for pass 10. Validation
reconstructs independent bars and reports original-unit errors, candle and
range directions, quote and eligibility diagnostics, and embedding statistics.
The run reports locally to Experiment Review.

Launch the following command from the hash-verified laptop snapshot with the
laptop ml4t environment and PYTHONDONTWRITEBYTECODE=1.

```powershell
python -B -u -m research.bar_gpt.phase0_v8.run_train `
  --parent C:/TradingML/runtimes/bar_gpt/phase2-v6-midpoint-separate-full20-20261130 `
  --output C:/TradingML/runtimes/bar_gpt/phase0-v8-v29-phase2-full10-20261201 `
  --source-revision <immutable-git-revision>
```

Set the runtime's STOP marker for a graceful pause. Once operator intent
permits restart, use the same output, revision and flags with `--resume`.
The trainer restores the checkpoint's optimizer, RNG and bar cursor.
`checkpoint_last.pt` and `checkpoint_best.pt` contain the updated per-bar
encoder parameters. Rebuild the V29 model from the pinned teacher and
calibration and apply those parameters to consume the new encoder.

## Extend the completed run

Use `run_extension --extension-parent <completed-run> --output <new-run>
--source-revision <deployed-revision> --start-lr 5e-6 --end-lr 1e-6`.
The separate run continues the final optimizer, RNG, and global step
for 20 more complete passes on the original sealed pools. The cosine
schedule changes once per pass. Full validation retains the original
holdout and runs after each pass. The extension starts with a verified
copy of the original best, so it can select the strongest full-validation
checkpoint across passes 1–30 without modifying the original run.

Run `run_batch_comparison` with the same parent, source revision and starting
rate and a separate output directory to compare 16K, 32K and 65K batches.
Each size sees two matched training prefixes starting from the same weights,
optimizer and RNG state. Full validation uses one fixed batch size. A
smaller size must improve validation loss on both prefixes to replace 65K.
Pass the completed comparison to `run_extension --batch-comparison <report>`
to bind the chosen training batch and keep validation comparable.

To continue the completed thirty-pass run for another five passes, point
`--extension-parent` at the completed continuation and pass
`--additional-passes 5 --start-lr 1e-6 --end-lr 1e-6`. The follow-up inherits
the selected training batch and fixed validation batch, opens the original
sealed pools, and preserves the best full-validation checkpoint through pass 35.

Checkpoint selection uses the V8 reconstruction objective
`0.5 × price_loss + 0.5 × activity_loss + 0.1 × coordinate_loss`.
The older Phase 0 diagnostic is recorded separately as
`legacy_reconstruction_loss`. For a paused continuation created before this
fix, use `--resume --upgrade-reporting-from <previous-execution-revision>`
with the deployed revision. The repair preserves the original files,
reconstructs historical scores from their components, and retains the
optimizer state and cursor. It requires the corrected winner's weights
to be present in the saved best or final checkpoint.
### Candle geometry follow-up

`python -B -m research.bar_gpt.phase0_v8.run_geometry --phase2-parent <stopped-phase2-run> --physical-bars <sealed-physical-bar-root> --output <new-runtime> --source-revision <snapshot-revision>`

Starts from the exact frozen Phase 0 weights named by the stopped Phase 2 run.
The run uses five full passes at a fixed learning rate of `5e-6`, a fresh
AdamW optimizer, and local reports. Resume the same run with `--resume`.

The objective retains the standard price, activity and coordinate losses and
adds signed body, wick-length and OHLC consistency losses, each weighted 0.1.
The new losses use log-basis points and check source validity. The decoder
projects high and low outside the body. The wick and consistency penalties
operate before projection, so negative extensions still receive gradients.
The report counts OHLC violations before and after projection.

Pass `--continue-from <completed-geometry-runtime>` with a new output directory
to run passes 6–10 at a fixed `2e-6`. The continuation carries forward the final
optimizer and RNG state, the overall step, and the verified best checkpoint.
Use `--additional-passes 3 --continuation-rate 1e-6` to append three passes at
that fixed rate to any completed geometry segment.
