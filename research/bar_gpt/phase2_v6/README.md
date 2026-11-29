# Phase 2 frozen physical-bar cache trial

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
