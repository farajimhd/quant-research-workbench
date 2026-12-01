# Phase 2 V7 bounded trials

Use the stopped, verified V6 midpoint checkpoint and its certified release.
The runner tests the four combinations of last-1s and per-timeframe anchors
for price and activity. It keeps the V6 bar MLP, temporal MLP, quote projection,
joint embedding, forecast heads and affine readout. The bar MLP and readout
now train with the temporal model. Recenter the reused output rows whose
coordinates change and use a fresh AdamW at a fixed learning rate of 3e-5.

Every valid OHLC input and target is a log price relative to the same known
trade close for its policy. For volume, bid/ask sizes, and counts, subtract
the corresponding log1p reference. Use the most recent available field in
the policy's completed 64-bar context and use zero activity as the fallback
when the context has no observation. Masks describe actual source validity.
Keep canonical bar shape, source prices, and causal clocks intact.
The exported embedding enters the learned forecast readout. The known anchor
is used for the deterministic native-unit inverse.

Cache physical bar coordinates and apply the relative shift algebraically.
With per-timeframe price and activity, a completed endpoint determines the
whole normalized window. Reuse that window's differentiable encoding within
an optimizer update. Across updates, reuse only physical input data.

The runner profiles batch size and dense-layer precision on the same sample.
Training arms share one sampled train traversal and holdout. The final audit
uses another group of held-out instruments, after selecting on development.
The selection score is the mean log MAE ratio to persistence across the five
first horizons. The report also retains midpoint-relative MAE and direction,
the exact-one-second subset, activity MAE, negative activity and worst frame.

```powershell
$env:PYTHONDONTWRITEBYTECODE = "1"
python -B -m research.bar_gpt.phase2_v7.run_trials --parent <stopped-v6> --output <new-runtime> --source-revision <deployed-commit>
```

Runtime outputs include the cohort and profile receipts, per-arm manifests,
comparison, checkpoints and winner audit. This command runs bounded trials.

For target-only training, use `research.bar_gpt.phase2_v7.run_target_trials`
with the same three arguments. It uses all V6 input transforms, the frozen
V29 per-bar path, and the saved V6 forecaster. Only the repurposed readout
rows are recentered. It compares each of the four target policies against
an inherited V6 control on the same V7 cohorts, with matched short passes
and fresh AdamW for each arm. Evaluation includes a separate audit for the
selected target policy and the V6 control. The large-batch profile measures
the standard 8,192-origin update path with both policies.
