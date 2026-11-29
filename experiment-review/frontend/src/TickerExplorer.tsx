/// <reference types="vite/client" />
import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, ExternalLink } from "lucide-react";
import type { ChartPayload } from "../shared/chart/app/components/ChartPanel";
import { integer, movesV2, number, pricesV2, useRead, type Detail, type Evaluation } from "./data";
import type { Bucket } from "./Panels";

const ChartPanel = lazy(() => import("../shared/chart/app/components/ChartPanel").then(module=>({default:module.ChartPanel})));

const columns = [
  ["ticker", "Ticker"], ["horizon", "Horizon"], ["count", "Pairs"], ["mae", "MAE $"],
  ["baseline_mae", "Baseline MAE $"], ["direction_pct", "Direction %"],
  ["signed_bias", "Bias $"], ["error_sum", "Total error $"],
] as const;
const scopes = [["training", "Training sample"], ["development", "Development"], ["validation", "Validation"]] as const;
const frames = ["1s", "10s", "1m", "1h", "daily"];
type Scope = typeof scopes[number][0];
type Column = typeof columns[number][0];
type TickerPage = Detail & { total: number };
export type TickerSelection = {
  instrument: string; ticker: string; horizon: string; report: Evaluation; bucket: Bucket | null;
};

export function TickerExplorer({ base, reports, selected, horizon, bucket, open }: {
  base: string; reports: Evaluation[]; selected?: Evaluation; horizon: string; bucket: Bucket | null;
  open: (selection: TickerSelection) => void;
}) {
  const [scope, setScope] = useState<Scope>("development");
  const [filters, setFilters] = useState<Partial<Record<Column,string>>>({});
  const [applied, setApplied] = useState(filters);
  const [sort, setSort] = useState<Column>("error_sum");
  const [descending, setDescending] = useState(true);
  const [page, setPage] = useState(1);
  const [size, setSize] = useState(25);
  const [matchHorizon, setMatchHorizon] = useState(true);
  const [matchBucket, setMatchBucket] = useState(true);
  const selection = reports.find(report => report.scope === scope) ??
    (reports.every(report=>!scopes.some(([value])=>value===report.scope)) ? selected : undefined);
  const bucketFilter = matchBucket ? bucket : null;
  const key = [scope, matchHorizon ? horizon : "", bucketFilter?.price, bucketFilter?.move].join(":");
  useEffect(() => { setPage(1); }, [key]);
  useEffect(() => {
    const timer = window.setTimeout(() => { setApplied(filters); setPage(1); }, 220);
    return () => window.clearTimeout(timer);
  }, [filters]);

  const params = new URLSearchParams({ scope:selection?.scope ?? scope, sort, order:descending ? "desc" : "asc",
    page:String(page), size:String(size) });
  if (selection?.step !== undefined) params.set("step", String(selection.step));
  if (matchHorizon) params.set("horizon", horizon);
  if (bucketFilter) {
    params.set("price", String(bucketFilter.price));
    params.set("move", String(bucketFilter.move));
  }
  for (const [column, query] of Object.entries(applied)) if (query?.trim()) params.set("f_"+column,query.trim());
  const response = useRead<TickerPage>(base && selection ? base+"/ticker-page?"+params : null,10000);
  const data = response.data;
  const pages = Math.max(1,Math.ceil((data?.total ?? 0)/size));
  useEffect(() => { if (data && page>pages) setPage(pages); }, [data, page, pages]);
  const toggle = (column: Column) => {
    setDescending(sort === column ? !descending : column !== "ticker" && column !== "horizon");
    setSort(column);
    setPage(1);
  };

  return <div className="review-ticker-explorer">
    <div className="review-ticker-toolbar">
      <div className="review-scope-buttons" aria-label="Evaluation dataset">
        {scopes.map(([value,label]) => <button key={value} type="button" aria-pressed={value===scope}
          onClick={()=>{setScope(value);setPage(1);}}>{label}</button>)}
      </div>
      <span className="review-muted">{selection ? `Step ${integer(selection.step)} · ${integer(selection.sessions)} sessions` : "No evaluation saved"}</span>
    </div>
    <div className="review-ticker-toolbar review-ticker-constraints">
      <label><input type="checkbox" checked={matchHorizon} onChange={e=>setMatchHorizon(e.target.checked)}/> Match breakdown horizon ({horizon})</label>
      {bucket && <label><input type="checkbox" checked={matchBucket} onChange={e=>setMatchBucket(e.target.checked)}/>
        Match bucket ({pricesV2[bucket.price]} · {movesV2[bucket.move]} bps)</label>}
      <button type="button" className="button secondary compact" disabled={!Object.values(filters).some(Boolean)} onClick={()=>setFilters({})}>Clear column filters</button>
    </div>
    <div className="review-table-scroll review-ticker-table">
      <table className="review-table"><thead>
        <tr>{columns.map(([column,label])=><th key={column} scope="col"
          aria-sort={sort===column ? descending ? "descending" : "ascending" : "none"}>
          <button type="button" onClick={()=>toggle(column)}>{label}{sort===column && (descending ? <ArrowDown size={13}/> : <ArrowUp size={13}/>)}</button>
        </th>)}</tr>
        <tr>{columns.map(([column,label])=><th key={column}>
          <input aria-label={`Filter ${label}`} value={filters[column] ?? ""}
            onChange={e=>setFilters({...filters,[column]:e.target.value})}
            placeholder={column==="ticker" ? "Symbol" : column==="horizon" ? "1s/h01" : "e.g. >= 1"} />
        </th>)}</tr>
      </thead><tbody>
        {data?.rows.map(row=><tr key={`${row.instrument_key ?? row.ticker}:${row.horizon}`}>
          {columns.map(([column])=><td key={column}>{column==="ticker" && selection ? <button className="review-ticker-link"
            type="button" onClick={()=>open({ instrument:String(row.instrument_key ?? row.ticker), ticker:String(row.ticker),
              horizon:String(row.horizon ?? horizon), report:selection, bucket:bucketFilter })}>{row.ticker}<ExternalLink size={11}/></button>
            : typeof row[column]==="number" ? number(row[column],column==="count" ? 0 : 4) : row[column] ?? "—"}</td>)}
        </tr>)}
      </tbody></table>
    </div>
    {response.error && <p role="status" className="review-empty">{response.error}</p>}
    {selection && !response.error && !data && <p className="review-empty">Loading ticker metrics…</p>}
    {data && !data.available && <p className="review-empty">This evaluation has no saved ticker metrics.</p>}
    {data?.available && data.total===0 && <p className="review-empty">No rows match these filters.</p>}
    {data?.available && <footer className="review-ticker-toolbar review-pager">
      <span>{data.total ? integer((page-1)*size+1) : "0"}–{integer(Math.min(page*size,data.total))} of {integer(data.total)} rows</span>
      <label>Rows <select value={size} onChange={e=>{setSize(Number(e.target.value));setPage(1);}}>
        {[25,50,100,200].map(n=><option key={n}>{n}</option>)}
      </select></label>
      <div><button type="button" className="button secondary compact" aria-label="Previous ticker page" disabled={page===1} onClick={()=>setPage(page-1)}><ChevronLeft size={14}/></button>
        <span>Page {integer(page)} of {integer(pages)}</span>
        <button type="button" className="button secondary compact" aria-label="Next ticker page" disabled={page>=pages} onClick={()=>setPage(page+1)}><ChevronRight size={14}/></button>
      </div>
    </footer>}
  </div>;
}

type OHLC = (number | null)[];
type Bar = { time: number; ohlc: OHLC; volume: number | null };
type ForecastPath = { origin: number; context: Bar[];
  outcomes: { horizon: number; actual: Bar | null; predicted: OHLC; close_error: number | null }[] };
const clock = new Intl.DateTimeFormat("en-US",{ timeZone:"America/New_York", dateStyle:"medium",timeStyle:"medium" });
function candle(time: number, prices?: OHLC) {
  const [open,high,low,close] = prices ?? [];
  if (open == null || high == null || low == null || close == null
      || low>Math.min(open,close) || high<Math.max(open,close)) return [];
  return [{time,open,high,low,close}];
}

export function OriginChart({ base, selection, theme }: { base: string; selection?: TickerSelection; theme: string }) {
  const [timeframe, setTimeframe] = useState(selection?.horizon.split("/")[0] ?? "1s");
  const [picked, setPicked] = useState("");
  const [series, setSeries] = useState({ forecast:true, errors:true });
  const [matchBucket, setMatchBucket] = useState(true);
  const report = selection?.report;
  const args = new URLSearchParams({ scope:report?.scope ?? "", step:String(report?.step ?? ""),
    instrument:selection?.instrument ?? "", horizon:selection?.horizon ?? "" });
  if (matchBucket && selection?.bucket) {
    args.set("price", String(selection.bucket.price));
    args.set("move", String(selection.bucket.move));
  }
  const source = useRead<Detail>(selection ? base+"/forecasts?"+args : null);
  const samples = source.data;
  const available = useMemo(()=>[...(samples?.rows ?? [])].filter(row=>row.path_id)
    .sort((a,b)=>Number(b.abs_error)-Number(a.abs_error)),[samples]);
  const example = available.find(row=>row.path_id===picked) ?? available[0];
  const pathArgs = new URLSearchParams({ scope:report?.scope ?? "", step:String(report?.step ?? ""),
    id:String(example?.path_id ?? ""), timeframe });
  const response = useRead<ForecastPath>(example ? base+"/forecast-path?"+pathArgs : null);
  const path = response.data;
  const payload = useMemo<ChartPayload|null>(() => {
    if (!path) return null;
    const color = getComputedStyle(document.documentElement).getPropertyValue("--metric-accent-4").trim();
    const realized = path.outcomes.flatMap(row=>row.actual ? [row.actual] : []);
    const candles = [...path.context,...realized].flatMap(bar=>candle(bar.time,bar.ohlc));
    const forecast = path.outcomes.flatMap(row=>row.actual ? candle(row.actual.time,row.predicted) : []);
    const close = path.outcomes.flatMap(row=>row.actual && row.predicted[3]!=null ?
      [{time:row.actual.time,value:row.predicted[3]}] : []);
    const errors = path.outcomes.flatMap(row=>row.actual && row.close_error!=null ?
      [{time:row.actual.time,value:row.close_error}] : []);
    const volume = [...path.context,...realized].flatMap(bar=>bar.volume!=null && candles.some(c=>c.time===bar.time)
      ? [{time:bar.time,value:bar.volume,color}] : []);
    return {
      timeframe, candles, volume, regions:[], markers:[],
      forecast_candles:series.forecast ? forecast.map(bar=>({...bar,color:"transparent",borderColor:color,wickColor:color})) : [],
      overlay_series:series.forecast ? [{column:"forecast",label:"Forecast close",style:"line",color,lineStyle:"dashed",
        lineWidth:2,affectsPriceScale:true,data:close}] : [],
      oscillator_series:series.errors ? [{column:"error",label:"Forecast close error $",style:"histogram",color,lineWidth:1,data:errors}] : [],
    };
  },[path,timeframe,series,theme]);
  if (!selection) return <p className="review-empty">Choose a ticker in Ticker Explorer to open its forecast chart.</p>;
  return <div className="review-origin">
    <div className="review-ticker-toolbar">
      <strong>{selection.ticker}</strong>
      <span className="review-muted">{scopes.find(([scope])=>scope===report?.scope)?.[1]} · step {integer(report?.step)}</span>
      {available.length>0 && <label>Sampled origin <select value={String(example?.path_id ?? "")} onChange={e=>setPicked(e.target.value)}>
        {available.map(row=><option key={row.path_id} value={String(row.path_id)}>
          {clock.format(new Date(String(row.origin_at)))} ET · {number(Number(row.abs_error),4)} USD error
        </option>)}
      </select></label>}
    </div>
    {!samples && <p className="review-empty">{source.error ?? "Loading sampled origins…"}</p>}
    {samples && !available.length && <p className="review-empty">No chart-ready sampled origins for this ticker and selection.</p>}
    {selection.bucket && <label><input type="checkbox" checked={matchBucket}
      onChange={e=>{setMatchBucket(e.target.checked);setPicked("");}} /> Limit origins to the selected price × move bucket</label>}
    {example && <>
      <div className="review-ticker-toolbar review-ticker-constraints">
        <span>Solid candles · observed context and realized targets</span>
        {path && <span className="review-muted">Origin {clock.format(path.origin*1000)} ET</span>}
        <label><input type="checkbox" checked={series.forecast} onChange={e=>setSeries({...series,forecast:e.target.checked})}/> Forecast candles and close</label>
        <label><input type="checkbox" checked={series.errors} onChange={e=>setSeries({...series,errors:e.target.checked})}/> Close errors</label>
      </div>
      <Suspense fallback={<p className="review-empty">Loading chart tools…</p>}>
      <ChartPanel key={`${example.path_id}:${timeframe}`} persistedOnly toolbarVariant="compact" tickerEditable={false}
        showIndicatorControls={false} showSupervisionControls={false} showReferenceLine enableFullscreen
        settingsStorageKey="experiment-review:forecast-chart" ticker={selection.ticker} timeframe={timeframe}
        timeframes={frames} onTimeframeChange={setTimeframe} onTickerChange={()=>{}}
        onVisibleColumnsChange={()=>{}} visibleColumns={["forecast","error"]} featureOptions={[]} indicatorOptions={[]}
        reference={path?.context.at(-1) ? {time:path.context.at(-1)?.time,label:"Last completed input bar"} : undefined}
        payload={payload} loading={!response.error && !path} errorMessage={response.error} baseHeight={350} initialFitMode="all_loaded" />
      </Suspense>
      {path && <div className="review-table-scroll"><table className="review-table"><thead><tr>
        {["Horizon","Target close (ET)","Actual close $","Forecast close $","Signed close error $"].map(label=><th key={label}>{label}</th>)}
      </tr></thead><tbody>{path.outcomes.map(row=><tr key={row.horizon}><th>{timeframe} · {row.horizon}</th>
        <td>{row.actual ? clock.format(row.actual.time*1000) : "Unavailable"}</td>
        <td>{number(row.actual?.ohlc[3],4)}</td><td>{number(row.predicted[3],4)}</td><td>{number(row.close_error,4)}</td>
      </tr>)}</tbody></table></div>}
    </>}
  </div>;
}
