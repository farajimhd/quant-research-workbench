import { useMemo } from "react";
import { CurveChart } from "./Chart";
import { integer, number, value, useLocal, useRead, movesV1, movesV2, pricesV2,
  type Run, type Report, type Evaluation, type Points, type Detail } from "./data";

export type Bucket = { price: number; move: number };
const PRIMARY_KEYS = ["development/loss", "validation/loss", "train/loss", "train/origins_per_second", "train/learning_rate"];

export function Curves({ base, theme, select }: { base: string; theme: string; select?: (step: number) => void }) {
  const keys = useRead<string[]>(base ? base + "/metrics" : null, 6000).data ?? [];
  const [requested, setRequested] = useLocal("experiment-review:curve-metric","");
  const key = keys.includes(requested) ? requested : PRIMARY_KEYS.find(k => keys.includes(k)) ?? keys[0] ?? "";
  const mode = key.endsWith("/loss") && PRIMARY_KEYS.slice(0, 3).includes(key);
  const selected = useRead<Points>(key ? base + "/series?key=" + encodeURIComponent(key) : null, 6000);
  const dev = useRead<Points>(mode && key !== "development/loss" && keys.includes("development/loss")
    ? base + "/series?key=development%2Floss" : null, 6000);
  const val = useRead<Points>(mode && key !== "validation/loss" && keys.includes("validation/loss")
    ? base + "/series?key=validation%2Floss" : null, 6000);
  const curves = useMemo(() => [
    { label: key === "development/loss" ? "Development" : key === "validation/loss" ? "Validation" : key,
      points: selected.data ?? [], color: "--metric-accent-4" },
    { label: "Development", points: dev.data ?? [], color: "--metric-accent-2" },
    { label: "Validation", points: val.data ?? [], color: "--metric-accent-3" },
  ], [key, selected.data, dev.data, val.data]);
  return <div className="review-curve">
    <div className="review-panel-controls"><label>Metric <select aria-label="Metric" value={key} onChange={e => setRequested(e.target.value)}>
      {keys.map(k => <option key={k}>{k}</option>)}</select></label>
      <span className="review-muted">Optimizer step · click a point to select the nearest saved evaluation</span>
    </div>
    {selected.error && <p role="status" className="review-muted">{selected.error}</p>}
    <CurveChart curves={curves} theme={theme} select={select} />
    <div className="review-legend">{curves.filter(c => c.points.length).map(c =>
      <span key={c.label}><i style={{ background: `var(${c.color})` }} />{c.label}</span>)}</div>
  </div>;
}

export function Breakdown({ report, selected, onSelect, bucket, setBucket, reports, horizon, setHorizon, reportId }:
  { report?: Report; selected?: Evaluation; onSelect: (id: string) => void; bucket: Bucket | null;
    setBucket: (b: Bucket | null) => void; reports: Evaluation[]; horizon: string; setHorizon: (h: string) => void; reportId: string }) {
  const [metric, setMetric] = useLocal("experiment-review:breakdown-metric","skill");
  const [view, setView] = useLocal("experiment-review:breakdown-view","heatmap");
  const v2 = report?.move_grouping_version === 2;
  const stem = v2 ? "fine_move_v2" : "fine_move";
  const prices = v2 ? pricesV2 : pricesV2.slice(0, 4).concat("$100+");
  const moves = v2 ? movesV2 : movesV1;
  const horizons = useMemo(() => Array.from(new Set(Object.keys(report ?? {})
    .filter(key => key.includes(`/trade/${stem}/-1/`)).map(key => key.split("/trade/")[0])))
    .sort((a,b) => ["1s","10s","1m","1h","daily"].indexOf(a.split("/")[0]) -
                   ["1s","10s","1m","1h","daily"].indexOf(b.split("/")[0]) || a.localeCompare(b)), [report, stem]);
  const base = `${horizon}/trade/`;
  const mae = value(report, base+"comparable_close_mae");
  const baseline = value(report, base+"persistence_close_mae");
  return <>
    <div className="review-panel-controls">
      <label>Evaluation <select aria-label="Evaluation" value={reportId} onChange={e => onSelect(e.target.value)}>
        {reports.map(r => <option key={r.id} value={r.id}>{r.scope} · {integer(r.step)} · {r.id.replace(".json","")}</option>)}
      </select></label>
      <label>Horizon <select aria-label="Horizon" value={horizon} onChange={e => setHorizon(e.target.value)}>
        {[...new Set([horizon,...horizons])].map(k => <option key={k}>{k}</option>)}</select></label>
      <label>Show <select aria-label="Displayed metric" value={metric} onChange={e => setMetric(e.target.value)}>
        <option value="skill">MAE skill (%)</option><option value="direction_accuracy_pct">Direction hit (%)</option>
        <option value="close_mae">MAE ($)</option><option value="count">Pairs</option>
      </select></label>
      {v2 && <label>View <select aria-label="View" value={view} onChange={e=>setView(e.target.value)}>
        <option value="heatmap">Price × bps</option><option value="dollars">Dollar moves</option>
        <option value="prices">Price summary</option></select></label>}
    </div>
    <div className="review-evidence">
      <span>Step <b>{integer(selected?.step)}</b></span><span>Origins <b>{integer(selected?.origins)}</b></span>
      <span>Model MAE <b>${number(mae,4)}</b></span><span>Last-close MAE <b>${number(baseline,4)}</b></span>
    </div>
    {!horizons.length ? (report ? <div className="review-table-scroll"><table className="review-table"><thead><tr>
      <th>Evaluation metric</th><th>Value</th></tr></thead><tbody>{Object.entries(report)
        .filter(([key,v])=>typeof v==="number" && key!=="step").slice(0,100).map(([key,v])=><tr key={key}>
          <th>{key}</th><td>{number(v as number,5)}</td></tr>)}</tbody></table></div>
      : <p className="review-empty">No saved evaluation is available for this run.</p>)
    : view==="dollars" && v2 ? <div className="review-table-scroll"><table className="review-table"><thead><tr>
      <th>Actual move ($)</th><th>Pairs</th><th>Direction %</th><th>MAE $</th><th>Baseline $</th></tr></thead>
      <tbody>{["<−5","−5 to −1","−1 to −.25","−.25 to −.05","−.05 to −.01","−.01 to 0","Exact flat",
        "0 to +.01","+.01 to +.05","+.05 to +.25","+.25 to +1","+1 to +5",">+5"].map((label,i) => {
        const prefix=base+`dollar_move/${i}/`;
        return <tr key={label}><th>{label}</th>{["count","direction_accuracy_pct","close_mae","persistence_close_mae"].map((field,j) =>
          <td key={field}>{number(value(report,prefix+field),j===0?0:4)}</td>)}</tr>;
      })}</tbody></table></div>
    : view==="prices" && v2 ? <div className="review-table-scroll"><table className="review-table"><thead><tr>
      <th>Starting price</th><th>Pairs</th><th>MAE $</th><th>Base $</th><th>MAE bps</th><th>Base bps</th><th>Dollar error %</th>
    </tr></thead><tbody>{prices.map((price,i)=><tr key={price}><th>{price}</th>{[
      "count","close_mae","persistence_close_mae","mae_bps","baseline_bps","error_share_pct",
    ].map((field,j)=><td key={field}>{number(value(report,base+`price_summary/${i}/`+field),j===0?0:4)}</td>)}</tr>)}</tbody></table></div>
    : <div className="review-table-scroll"><table className="review-table review-heatmap">
      <thead><tr><th>Actual move (bps)</th>{prices.map(p => <th key={p}>{p}</th>)}</tr></thead>
      <tbody>{moves.map((m, move) => <tr key={m}><th>{m}</th>{prices.map((p, price) => {
        const prefix = base+`${stem}/${price}/${move}/`;
        const n = value(report,prefix+"count");
        const err = value(report,prefix+"close_mae"), ref = value(report,prefix+"persistence_close_mae");
        const score = ref && err !== undefined ? 100*(1-err/ref) : undefined;
        const shown = metric === "skill" ? score : value(report,prefix+metric);
        const picked = bucket?.move === move && bucket.price === price;
        return <td key={p} className={score === undefined || metric !== "skill" ? "" : score < 0 ? "under" : score > 0 ? "over" : ""}>
          <button type="button" disabled={!n} aria-pressed={picked} onClick={() => setBucket(picked ? null : { price,move })}
            title={`${p} · ${m} bps · ${integer(n)} pairs · ${number(score,1)}% skill`}>{number(shown,metric==="count"?0:metric==="close_mae"?4:1)}</button>
        </td>;
      })}</tr>)}</tbody></table></div>}
    <p className="review-muted">{v2 ? "Exact flat is separate from nonzero moves inside 1 bp." : "Legacy buckets are displayed in bps. The center includes moves within ±1 bp."}
      {bucket && ` Selected · ${prices[bucket.price] ?? "—"} · ${moves[bucket.move] ?? "—"} bps.`}</p>
  </>;
}

export function Evidence({ base, kind, report, horizon, bucket }: { base: string; kind: "tickers" | "forecasts";
  report?: Evaluation; horizon: string; bucket: Bucket | null }) {
  const filters = new URLSearchParams({ horizon });
  if (report?.step !== undefined) {
    filters.set("step", String(report.step));
    filters.set("scope", report.scope);
  }
  if (bucket) {
    filters.set("price", String(bucket.price));
    filters.set("move", String(bucket.move));
  }
  const endpoint = useRead<Detail>(base ? base + "/" + kind + "?" + filters : null,10000);
  const [ticker, setTicker] = useLocal("experiment-review:"+kind+":ticker","");
  const [sort, setSort] = useLocal("experiment-review:"+kind+":sort","error_sum");
  const data = endpoint.data;
  const rows = useMemo(() => {
    const term = ticker.trim().toUpperCase();
    const rank = kind === "tickers" ? sort : "abs_error";
    return (data?.rows ?? []).filter(r => [r.ticker,r.instrument_key].some(
      key => String(key ?? "").toUpperCase().includes(term),
    )).sort((a,b) => Number(b[rank] ?? -Infinity)-Number(a[rank] ?? -Infinity));
  },[data, ticker, sort, kind]);
  const headings = kind==="tickers"
    ? [["ticker","Ticker"],["count","Pairs"],["mae","MAE $"],["baseline_mae","Base $"],["direction_pct","Dir %"],["signed_bias","Bias $"],["error_sum","Total error $"]]
    : [["ticker","Ticker"],["origin_at","Origin"],["target_at","Target close"],["elapsed_seconds","Elapsed s"],["last_close","Last $"],["actual_close","Actual $"],["forecast_close","Forecast $"],["abs_error","Error $"]];
  if (!data?.available) return <p className="review-empty">{endpoint.error ?? (data
    ? `No saved ${kind === "tickers" ? "per-ticker metrics" : "forecast examples"} for this evaluation. Select a newer evaluation with saved detail.`
    : "Checking local artifacts…")}</p>;
  return <><div className="review-panel-controls"><label>Ticker <input type="search" value={ticker} onChange={e=>setTicker(e.target.value)} placeholder="Search symbol or instrument key" /></label>
    {kind === "tickers" && <label>Rank by <select value={sort} onChange={e=>setSort(e.target.value)}><option value="error_sum">Total error</option><option value="mae">MAE</option><option value="count">Pairs</option></select></label>}
    <span>{integer(rows.length)} matching rows{data.truncated ? " · artifact preview limit" : ""}</span>
  </div>{kind==="forecasts" && data.schema==="bargpt-forecast-evidence-v1" && <p className="review-muted">
    Sampled forecast errors and extreme moves from the selected evaluation.
  </p>}{rows.length===0 && <p className="review-empty">No rows match the current filters.</p>}
  <div className="review-table-scroll"><table className="review-table"><thead><tr>{headings.map(([key,label])=><th key={key}>{label}</th>)}</tr></thead>
    <tbody>{rows.slice(0,200).map((r,i)=><tr key={i}>{headings.map(([key])=><td key={key}>{typeof r[key]==="number" ? number(r[key] as number,4) : r[key] ?? "—"}</td>)}</tr>)}</tbody>
  </table></div>{rows.length>200 && <p className="review-muted">Showing the first 200 rows. Refine the filters to inspect additional records.</p>}</>;
}

export function Comparison({ run, runs, theme }: { run: Run; runs: Run[]; theme: string }) {
  const [other, setOther] = useLocal("experiment-review:compare-run","");
  const otherRun = runs.find(r=>r.id===other);
  const [requested, setRequested] = useLocal("experiment-review:compare-metric","");
  const left = useRead<string[]>(`/api/runs/${run.id}/metrics`,6000).data ?? [];
  const right = useRead<string[]>(otherRun ? `/api/runs/${other}/metrics` : null,6000).data;
  const keys = right ? left.filter(key=>right.includes(key)) : left;
  const key = keys.includes(requested) ? requested : PRIMARY_KEYS.find(k=>keys.includes(k)) ?? keys[0];
  const a = useRead<Points>(key ? `/api/runs/${run.id}/series?key=${encodeURIComponent(key)}` : null,6000).data;
  const b = useRead<Points>(otherRun && key ? `/api/runs/${other}/series?key=${encodeURIComponent(key)}` : null,6000).data;
  const curves = useMemo(()=>[
    { label:run.name, points:a ?? [],color:"--metric-accent-4" },
    { label:otherRun?.name ?? "",points:b ?? [],color:"--metric-accent-3" },
  ],[run.name,otherRun?.name,a,b]);
  return <div className="review-curve">
    <div className="review-panel-controls"><label>Compare with <select value={other} onChange={e=>setOther(e.target.value)}>
      <option value="">Select run</option>{runs.filter(r=>r.id!==run.id).map(r=><option key={r.id} value={r.id}>{r.name}</option>)}</select></label>
      <label>Shared metric <select aria-label="Shared metric" value={key ?? ""} onChange={e=>setRequested(e.target.value)}>
        {keys.map(k=><option key={k}>{k}</option>)}</select></label>
    </div>
    <p className="review-muted">{otherRun ? (run.dataset && run.dataset===otherRun.dataset
      ? "Same certified dataset hash. Check objectives and evaluation coverage before comparing loss."
      : "Dataset identity differs or is unavailable. Curves are displayed separately for inspection.") : "Choose a second run to overlay the same metric key."}</p>
    <CurveChart curves={curves} theme={theme} />
  </div>;
}

export function RunLogs({ run }: { run: Run }) {
  const base="/api/runs/"+run.id;
  const keys=useRead<string[]>(base+"/metrics",6000).data ?? [];
  const [selected,setSelected]=useLocal("experiment-review:log-field","");
  const key=keys.includes(selected)?selected:keys.includes("train/loss")?"train/loss":keys[0];
  const rows=useRead<Points>(key ? base+"/recent?key="+encodeURIComponent(key) : null,4000).data ?? [];
  const percent = run.journal_bytes ? 100*run.indexed/run.journal_bytes : 0;
  return <><dl className="review-facts">
    <dt>Run</dt><dd>{run.name}</dd><dt>Stage</dt><dd>{run.stage ?? run.state}</dd>
    <dt>Journal indexed</dt><dd>{number(percent,1)}% · {number(run.indexed/1e6,1)} MB</dd>
    <dt>Malformed records</dt><dd>{integer(run.rejected)}</dd><dt>Code revision</dt><dd className="review-mono">{run.revision ?? "—"}</dd>
    <dt>Dataset SHA-256</dt><dd className="review-mono">{run.dataset ?? "—"}</dd>
  </dl><div className="review-panel-controls review-log-controls"><label>Journal field <select aria-label="Journal field" value={key ?? ""}
    onChange={e=>setSelected(e.target.value)}>{keys.map(k=><option key={k}>{k}</option>)}</select></label>
    <span className="review-muted">Latest 100 indexed points</span>
  </div><div className="review-table-scroll"><table className="review-table"><thead><tr><th>Step</th><th>Value</th></tr></thead>
    <tbody>{rows.map(([step,val])=><tr key={step}><th>{integer(step)}</th><td>{number(val,6)}</td></tr>)}</tbody>
  </table></div></>;
}
