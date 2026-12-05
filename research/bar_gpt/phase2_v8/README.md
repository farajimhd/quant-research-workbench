# Phase 2 V8 forming-candle continuation

V8 extends the frozen Phase 0 V8 encoder and V6 mixed-session forecast trunk
with forming heads for 10s, 1m, 1h and the regular NY daily session. The
nineteen fully future heads retain their target indices. The last completed
1s trade, bid and ask closes anchor every price head and its directional and
persistence metrics. V6 activity coordinates retain their own references.
A missing 1s price masks that stream's price supervision.

Forming clocks come from the origin and the bar calendar. Partial encoder
features use source-valid 1s bars at or before that clock. The supervision
bundle requires an origin strictly inside the scheduled interval and a
matching completed candle in the same certified physical pool.

Exact consistency requires an observed prefix and contiguous forecast
coverage of the rest of the interval. Trade OHLC and trade volume/count use
their corresponding reducers. Bid and ask close and size use the terminal
snapshot. Quote extrema are omitted because carried quote projections and
sparse publication can change the result of a simple rollup.
Where coverage is partial, causal observations and fully contained forecasts
impose one-sided bounds on trade high and low. Those bounds also apply to
hourly and daily candles whose full intervals exceed the finer forecast span.

Held-out reports add forming close MAE, persistence MAE and 1 bp down/up
recall for all three streams in five time-remaining bands. Consistency
coverage is reported separately for forming and next targets.

Run the module research.bar_gpt.phase2_v8.run_train with the laptop ml4t
Python from a hash-verified source snapshot. Supply --parent, --output and
--source-revision. First pass --profile-updates 120 with a dedicated profile
directory. Then launch the full run with --profile pointing to that
directory's forming-profile.json. Use --resume from the same snapshot to
continue an existing V8 run. Outputs and logs stay local.

Use --recover-nonfinite with the failed run as the parent after deploying a
numerical fix. The launcher requires the recorded error step and cursor to
match the verified checkpoint and retries the failed update in the new run.
The consistency term masks unavailable fields before inversion and uses
FP64 for native-unit rollups and the normalized residual.

The fork preserves the V6 cursor, held-out split, RNG, and 20-pass cosine
schedule. Adam state transfers by parameter name, with fresh slots for new
parameters and a fresh best-checkpoint comparison for the changed objective.

Use --batch-trials 8192 4096 16384 for a same-origin comparison. The study
selects the fastest batch with comparable persistence-relative MAE, individual
timeframe error, and directional recall. The selected profile can be passed
to the same full-run launcher.
