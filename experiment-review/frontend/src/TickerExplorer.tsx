/// <reference types="vite/client" />
import { lazy, Suspense, useEffect, useMemo, useRef, useState } from "react";
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, ExternalLink } from "lucide-react";
import type { ChartPanelHandle, ChartPayload, ChartViewport } from "../shared/chart/app/components/ChartPanel";
import { hasInconsistentRange } from "../shared/chart/app/components/ForecastCandleOverlay";
import { integer, movesV2, number, pricesV2, useRead, type Detail, type Evaluation } from "./data";
import { loadForecastSnapshot, saveForecastSnapshot } from "./forecastSnapshot";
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
type TickerPage = Detail & { total: number; horizons?: string[] };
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
  const [requestedHorizon, setRequestedHorizon] = useState("1s/h01");
  const [matchBucket, setMatchBucket] = useState(true);
  const selection = reports.find(report => report.scope === scope) ??
    (reports.every(report=>!scopes.some(([value])=>value===report.scope)) ? selected : undefined);
  const selectedHorizon = requestedHorizon==="follow" ? horizon : requestedHorizon;
  const matchingBucket = selectedHorizon===horizon ? bucket : null;
  const bucketFilter = matchBucket ? matchingBucket : null;
  const key = [scope, selectedHorizon, bucketFilter?.price, bucketFilter?.move].join(":");
  useEffect(() => { setPage(1); }, [key]);
  useEffect(() => {
    const timer = window.setTimeout(() => { setApplied(filters); setPage(1); }, 220);
    return () => window.clearTimeout(timer);
  }, [filters]);

  const params = new URLSearchParams({ scope:selection?.scope ?? scope, sort, order:descending ? "desc" : "asc",
    page:String(page), size:String(size) });
  if (selection?.step !== undefined) params.set("step", String(selection.step));
  if (selectedHorizon) params.set("horizon", selectedHorizon);
  if (bucketFilter) {
    params.set("price", String(bucketFilter.price));
    params.set("move", String(bucketFilter.move));
  }
  for (const [column, query] of Object.entries(applied)) if (query?.trim()) params.set("f_"+column,query.trim());
  const url = base && selection ? base+"/ticker-page?"+params : null;
  const response = useRead<TickerPage>(url,10000,`${base}:${scope}`);
  const current = "url" in response && response.url===url;
  const data = current ? response.data : undefined;
  const error = current ? response.error : undefined;
  const horizons = [...new Set([...(response.data?.horizons ?? []), selectedHorizon].filter(Boolean))]
    .sort((a,b)=>frames.indexOf(a.split("/")[0])-frames.indexOf(b.split("/")[0]) || a.localeCompare(b));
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
      <label>Horizon <select aria-label="Ticker horizon" value={requestedHorizon}
        onChange={e=>{setRequestedHorizon(e.target.value);setFilters(previous=>({...previous,horizon:""}));
          setApplied(previous=>({...previous,horizon:""}));setPage(1);}}>
        <option value="">All horizons</option>
        <option value="follow">Follow breakdown ({horizon})</option>
        {horizons.map(value=><option key={value}>{value}</option>)}
      </select></label>
      {matchingBucket && <label><input type="checkbox" checked={matchBucket} onChange={e=>setMatchBucket(e.target.checked)}/>
        Match bucket ({pricesV2[matchingBucket.price]} · {movesV2[matchingBucket.move]} bps)</label>}
      <button type="button" className="button secondary compact" disabled={!Object.values(filters).some(Boolean)} onClick={()=>setFilters({})}>Clear column filters</button>
    </div>
    <div className="review-table-scroll review-ticker-table">
      <table className="review-table"><thead>
        <tr>{columns.map(([column,label])=><th key={column} scope="col"
          aria-sort={sort===column ? descending ? "descending" : "ascending" : "none"}>
          <button type="button" onClick={()=>toggle(column)}>{label}{sort===column && (descending ? <ArrowDown size={13}/> : <ArrowUp size={13}/>)}</button>
        </th>)}</tr>
        <tr>{columns.map(([column,label])=><th key={column}>
          <input aria-label={`Filter ${label}`} value={filters[column] ?? ""} disabled={column==="horizon" && Boolean(selectedHorizon)}
            onChange={e=>setFilters({...filters,[column]:e.target.value})}
            placeholder={column==="ticker" ? "Symbol" : column==="horizon" ? "1s/h01" : "e.g. >= 1"} />
        </th>)}</tr>
      </thead><tbody>
        {data?.rows.map(row=><tr key={`${row.instrument_key ?? row.ticker}:${row.horizon}`}>
          {columns.map(([column])=><td key={column}>{column==="ticker" && selection ? <button className="review-ticker-link"
            type="button" onClick={()=>open({ instrument:String(row.instrument_key ?? row.ticker), ticker:String(row.ticker),
              horizon:String(row.horizon ?? (selectedHorizon || horizon)), report:selection, bucket:bucketFilter })}>{row.ticker}<ExternalLink size={11}/></button>
            : typeof row[column]==="number" ? number(row[column],column==="count" ? 0 : 4) : row[column] ?? "—"}</td>)}
        </tr>)}
      </tbody></table>
    </div>
    {error && <p role="status" className="review-empty">{error}</p>}
    {selection && !error && !data && <p className="review-empty">Loading ticker metrics…</p>}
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
const candleSides = ["trade", "bid", "ask"] as const;
type Side = typeof candleSides[number];
type ForecastBlock = Record<Side, Bar[]> & { timeframe: string; origin_count: number };
type ForecastPath = { origin: number; input_end: number; prediction_saved: boolean;
  outcomes: { horizon: number; actual: Bar | null; predicted: OHLC; close_error: number | null }[] };
type SavedChartData<T> = { url: string; data: T };
type ForecastBundle = {
  frames: Record<string, ForecastBlock>;
  paths: Record<string, Record<Side, Record<string, ForecastPath>>>;
};
type ForecastSnapshot = {
  base: string; selection?: TickerSelection; sampleHorizon: string; scope: string; samples: Detail;
  instrument: string; date: string; originId: string; timeframe: string; side: Side;
  series: { forecast: boolean; errors: boolean }; matchBucket: boolean;
  bundle?: SavedChartData<ForecastBundle>;
  // Older snapshots contain one path. Keep it displayable after a page reload.
  block?: SavedChartData<Record<string, ForecastBlock>>; path?: SavedChartData<Record<string, ForecastPath>>;
};
type OriginChartProps = {
  base: string; selection?: TickerSelection; reports: Evaluation[]; horizon: string; theme: string;
};
const clock = new Intl.DateTimeFormat("en-US",{ timeZone:"America/New_York", dateStyle:"medium",timeStyle:"medium" });
function candle(time: number, prices?: OHLC) {
  const [open,high,low,close] = prices ?? [];
  if (open == null || high == null || low == null || close == null
      || low>Math.min(open,close) || high<Math.max(open,close)) return [];
  return [{time,open,high,low,close}];
}

export function OriginChart(props: OriginChartProps) {
  const [restored, setRestored] = useState<ForecastSnapshot | null>();
  useEffect(()=>{
    if (props.selection) return;
    let active = true;
    void loadForecastSnapshot<ForecastSnapshot>().then(snapshot=>{
      if (active) setRestored(snapshot?.base===props.base ? snapshot : null);
    });
    return ()=>{active=false;};
  },[props.base, props.selection]);
  if (!props.selection && restored===undefined) return <p className="review-empty">Loading forecast chart…</p>;
  return <ForecastChart {...props} restored={props.selection ? undefined : restored ?? undefined}/>;
}

function ForecastChart({ base, selection: openedFromTicker, reports, horizon, theme, restored }: OriginChartProps & {
  restored?: ForecastSnapshot;
}) {
  const selection = openedFromTicker ?? restored?.selection;
  const [sampleHorizon] = useState(restored?.sampleHorizon ?? selection?.horizon ?? horizon);
  const [scope, setScope] = useState(restored?.scope ?? selection?.report.scope ?? "development");
  const [instrument, setInstrument] = useState(restored?.instrument ?? selection?.instrument ?? "");
  const [timeframe, setTimeframe] = useState(restored?.timeframe ?? sampleHorizon.split("/")[0]);
  const [side, setSide] = useState<Side>(restored?.side ?? "trade");
  const [selectedDate, setSelectedDate] = useState(restored?.date ?? "");
  const [picked, setPicked] = useState(restored?.originId ?? "");
  const chartRef = useRef<ChartPanelHandle>(null);
  const pendingOrigin = useRef("");
  const [series, setSeries] = useState(restored?.series ?? { forecast:true, errors:true });
  const [matchBucket, setMatchBucket] = useState(restored?.matchBucket ?? true);
  const [savedSelection, setSavedSelection] = useState<{ key: string; samples: Detail } | undefined>(
    () => restored ? {key:`${base}:${restored.scope}:${sampleHorizon}`,samples:restored.samples} : undefined);
  const report = reports.find(candidate=>candidate.scope===scope);
  const evaluationKey = `${base}:${scope}:${sampleHorizon}`;
  const args = new URLSearchParams({ scope, step:String(report?.step ?? ""), horizon:sampleHorizon });
  const source = useRead<Detail>(report?.step!=null ? base+"/forecasts?"+args : null, 6000, evaluationKey);
  const selectedSamples = savedSelection?.key===evaluationKey ? savedSelection.samples : undefined;
  const latestSamples = source.data;
  const samples = selectedSamples ?? latestSamples;
  const hasNewEvaluation = latestSamples?.available && latestSamples.step!=null
    && selectedSamples?.step!=null && latestSamples.step>selectedSamples.step;
  useEffect(()=>{
    // The writer rolls each scope's files. Poll for newer evaluations without
    // replacing the forecast already loaded into the chart.
    if (!selectedSamples && latestSamples?.available) {
      setSavedSelection({key:evaluationKey,samples:latestSamples});
    }
  },[evaluationKey,latestSamples,selectedSamples]);
  const rows = useMemo(()=>(samples?.rows ?? []).filter(row=>row.path_id && row.ticker),[samples]);
  const tickers = useMemo(()=>new Map(rows.map(row=>[String(row.instrument_key ?? row.ticker),String(row.ticker)] as const)
    .sort((a,b)=>a[1].localeCompare(b[1]))),[rows]);
  const selectedInstrument = instrument || tickers.keys().next().value || "";
  useEffect(()=>{
    if (!instrument && selectedInstrument) setInstrument(selectedInstrument);
  },[instrument,selectedInstrument]);
  const ticker = tickers.get(selectedInstrument) ?? (selection?.instrument===selectedInstrument ? selection?.ticker : undefined);
  const bucket = selection?.report.scope===scope && selection.instrument===selectedInstrument ? selection.bucket : null;
  const available = useMemo(()=>rows.filter(row=>String(row.instrument_key ?? row.ticker)===selectedInstrument &&
      (!matchBucket || !bucket || (row.price_band===bucket.price && row.move_bin===bucket.move)))
    .sort((a,b)=>Number(b.abs_error)-Number(a.abs_error)),[rows,selectedInstrument,matchBucket,bucket]);
  // The evidence writer records origin_at in New York time, the session calendar of the shard.
  const blocks = useMemo(() => {
    const sessions = new Map<string, typeof available>();
    for (const row of [...available].sort((a,b)=>String(a.origin_at).localeCompare(String(b.origin_at)))) {
      const date = String(row.origin_at).slice(0,10);
      const session = sessions.get(date);
      if (session) session.push(row);
      else sessions.set(date,[row]);
    }
    if (selectedDate && !sessions.has(selectedDate)) sessions.set(selectedDate,[]);
    return [...sessions.entries()].sort(([left],[right])=>left.localeCompare(right));
  }, [available,selectedDate]);
  const preferredDate = selectedDate || String(available[0]?.origin_at ?? "").slice(0,10);
  const blockIndex = blocks.findIndex(([date])=>date===preferredDate);
  const [blockDate, origins] = blocks[blockIndex] ?? ["", []];
  useEffect(()=>{
    if (blockDate && !selectedDate) setSelectedDate(blockDate);
  },[blockDate,selectedDate]);
  const example = origins.find(row=>row.path_id===picked) ?? origins[0];
  const blockKey = `${scope}:${selectedInstrument}:${blockDate}`;
  const preservedViewport = useMemo((): {current: ChartViewport | undefined} =>
    ({current:undefined}), [blockKey]);
  const originIndex = origins.indexOf(example);
  const chooseBlock = (index: number) => {
    pendingOrigin.current = "";
    setSelectedDate(blocks[index][0]);
    setPicked("");
  };
  const chooseOrigin = (id: string) => {
    if (id===example?.path_id) return;
    pendingOrigin.current = id;
    setPicked(id);
  };
  const originId = String(example?.path_id ?? "");
  // Pin all saved origins in this block, across timeframes and candle types.
  // Selecting another origin must never re-read a rolling evaluation archive.
  const blockOriginIds = useMemo(()=>[...new Set(rows
    .filter(row=>String(row.instrument_key ?? row.ticker)===selectedInstrument && String(row.origin_at).slice(0,10)===blockDate)
    .map(row=>String(row.path_id)))].sort(),[rows,selectedInstrument,blockDate]);
  const pathArgs = new URLSearchParams({ scope, step:String(samples?.step ?? report?.step ?? ""),
    id:originId, timeframe:"all" });
  const blockArgs = new URLSearchParams(pathArgs);
  blockArgs.set("id",String(origins[0]?.path_id ?? ""));
  pathArgs.set("context","0");
  pathArgs.set("side",side);
  const fallbackBlock = restored?.block?.url===base+"/forecast-block?"+blockArgs ? restored.block.data : undefined;
  const fallbackPath = restored?.path?.url===base+"/forecast-path?"+pathArgs ? restored.path.data : undefined;
  blockArgs.set("id",blockOriginIds[0] ?? "");
  for (const id of blockOriginIds) blockArgs.append("origin",id);
  const bundleUrl = blockOriginIds.length ? base+"/forecast-block?"+blockArgs : null;
  const restoredBundle = restored?.bundle;
  const cachedBundle = restoredBundle?.url===bundleUrl ? restoredBundle.data : undefined;
  const request = useRead<ForecastBundle>(cachedBundle ? null : bundleUrl);
  const bundle = cachedBundle ?? request.data;
  const blockData = bundle?.frames ?? fallbackBlock;
  const pathData = bundle?.paths[originId]?.[side] ?? fallbackPath;
  const frameBlock = blockData?.[timeframe];
  const visiblePath = pathData?.[timeframe];
  const canNavigateOrigins = Boolean(bundle && origins.length>1);
  useEffect(()=>{
    if (!bundleUrl || !bundle || !pathData || !samples?.available) return;
    const snapshot: ForecastSnapshot = {
      base, selection, sampleHorizon, scope, samples, instrument:selectedInstrument,
      date:blockDate, originId, timeframe, side, series, matchBucket,
      bundle:{url:bundleUrl,data:bundle},
    };
    void saveForecastSnapshot(snapshot);
  },[base,selection,sampleHorizon,scope,samples,selectedInstrument,blockDate,originId,timeframe,side,series,matchBucket,
    bundleUrl,bundle,pathData]);
  const observedBars = frameBlock?.[side];
  const observed = useMemo(() => {
    if (!observedBars) return null;
    // A missing observed candle must not remove its target clock from the forecast axis.
    const unplotted_candle_times: number[] = [];
    const bars = observedBars.flatMap(bar=>{
      const prices = candle(bar.time,bar.ohlc);
      if (!prices.length) unplotted_candle_times.push(bar.time);
      return prices.map(price=>({price,volume:bar.volume}));
    });
    const volumeColor = getComputedStyle(document.documentElement).getPropertyValue("--metric-accent-4").trim();
    return {
      candles:bars.map(bar=>bar.price),
      unplotted_candle_times,
      volume:side==="trade" ? bars.map(bar=>({time:bar.price.time,value:bar.volume ?? NaN,color:volumeColor})) : [],
    };
  }, [observedBars,side,theme]);
  const predictionSaved = visiblePath?.prediction_saved ?? true;
  const inputEnd = visiblePath?.input_end;
  const origin = visiblePath?.origin;
  const firstTarget = visiblePath?.outcomes.find(row=>row.actual)?.actual?.time;
  const lastTarget = visiblePath?.outcomes.filter(row=>row.actual).at(-1)?.actual?.time;
  useEffect(()=>{
    // The next path can be far outside the visible slice of the loaded block.
    // Reveal it once after explicit navigation, keeping both zoom levels.
    if (origin==null || !example || pendingOrigin.current!==example.path_id || !chartRef.current) return;
    pendingOrigin.current = "";
    chartRef.current.revealTimes(origin, lastTarget ?? origin);
  },[example,origin,lastTarget]);
  const reference = useMemo(()=>origin==null ? undefined :
    {time:origin,label:"Forecast origin",snapToCandle:false},[origin]);
  const forecast = useMemo(()=>(visiblePath?.outcomes ?? []).flatMap(row=>{
    const [open=null,high=null,low=null,close=null] = row.predicted;
    return row.actual ? [{time:row.actual.time,open,high,low,close}] : [];
  }),[visiblePath]);
  const inconsistent = forecast.filter(hasInconsistentRange).length;
  const payload = useMemo<ChartPayload|null>(() => {
    if (!observed) return null;
    const outcomes = visiblePath?.outcomes ?? [];
    const errors = outcomes.flatMap(row=>row.actual && row.close_error!=null ?
      [{time:row.actual.time,value:row.close_error}] : []);
    return {
      timeframe, ...observed, regions:[], markers:[],
      forecast_ohlc:series.forecast ? forecast : undefined,
      overlay_series:[],
      oscillator_series:predictionSaved && series.errors ? [{column:"error",label:"Forecast close error $",style:"histogram",
        color:"var(--canvas-link-orange)",opacity:0.52,lineWidth:1,axisTitle:"",lastValueVisible:false,data:errors}] : [],
    };
  },[observed,visiblePath,timeframe,predictionSaved,forecast,series]);
  return <div className="review-origin">
    <div className="review-ticker-toolbar">
      <label>Evaluation <select aria-label="Evaluation" value={scope}
        onChange={e=>{pendingOrigin.current="";setScope(e.target.value);setInstrument("");setPicked("");setSelectedDate("");}}>
        {scopes.map(([value,label])=><option key={value} value={value}>{label}</option>)}
      </select></label>
      <span className="review-muted">Step {integer(samples?.step ?? report?.step)} · sampled at {sampleHorizon}</span>
      {hasNewEvaluation && <button type="button" className="button secondary compact"
        onClick={()=>{pendingOrigin.current="";setSavedSelection({key:evaluationKey,samples:latestSamples});}}>
        Load step {integer(latestSamples.step)}
      </button>}
      <label>Ticker <select aria-label="Ticker" value={selectedInstrument} disabled={!tickers.size}
        onChange={e=>{pendingOrigin.current="";setInstrument(e.target.value);setPicked("");setSelectedDate("");}}>
        {selectedInstrument && !tickers.has(selectedInstrument) && <option value={selectedInstrument}>{ticker ?? "Selected ticker"}</option>}
        {!selectedInstrument && <option value="">No sampled tickers</option>}
        {[...tickers].map(([key,name])=><option key={key} value={key}>{name}</option>)}
      </select></label>
    </div>
    {!samples && <p className="review-empty">{source.error ??
      (report ? "Loading sampled origins…" : "No report has been saved for this evaluation scope.")}</p>}
    {samples && !available.length && !blockDate && <p className="review-empty">{!samples.available
      ? "No forecast samples saved for this evaluation step."
      : tickers.size ? "No sampled origins for this selection. Choose another ticker or clear the price × move filter."
      : "No chart-ready samples at this horizon."}</p>}
    {bucket && <label><input type="checkbox" checked={matchBucket}
      onChange={e=>{pendingOrigin.current="";setMatchBucket(e.target.checked);setPicked("");}} /> Limit origins to the selected price × move bucket</label>}
    {blockDate && <>
      <div className="review-ticker-toolbar review-ticker-constraints">
        <span>Session candles · ET{frameBlock ? ` · ${integer(origins.length)} saved origins of ${integer(frameBlock.origin_count)} source clocks` : ""}</span>
        {origin!=null && <span className="review-muted">Origin {clock.format(origin*1000)} ET</span>}
        {inputEnd!=null && inputEnd!==origin && <span className="review-muted">Last completed {timeframe} bar {clock.format(inputEnd*1000)} ET</span>}
        {!origins.length && <span role="status">No saved forecast origins for this block at this step.</span>}
        {predictionSaved ? <>
          <label><input type="checkbox" checked={series.forecast} onChange={e=>setSeries({...series,forecast:e.target.checked})}/>
            <span className="review-forecast-candle-key" aria-hidden="true"/> Forecast OHLC</label>
          {series.forecast && inconsistent>0 && <span>{integer(inconsistent)} inconsistent forecast OHLC ranges</span>}
          <label><input type="checkbox" checked={series.errors} onChange={e=>setSeries({...series,errors:e.target.checked})}/> Close errors</label>
        </> : <span className="review-muted">This evaluation saved trade forecasts only.</span>}
      </div>
      <Suspense fallback={<p className="review-empty">Loading chart tools…</p>}>
      <ChartPanel ref={chartRef} key={`${blockKey}:${timeframe}`}
        persistedOnly toolbarVariant="compact" tickerEditable={false} fitOnReferenceChange={false}
        preserveUserViewport preservedViewport={preservedViewport} initialFocusTime={firstTarget ?? origin} oscillatorHeightScale={0.5}
        showIndicatorControls={false} showSupervisionControls={false} showReferenceLine enableFullscreen={false}
        settingsStorageKey="experiment-review:forecast-chart" ticker={ticker ?? ""} timeframe={timeframe}
        timeframes={frames} onTimeframeChange={setTimeframe} onTickerChange={()=>{}}
        onVisibleColumnsChange={()=>{}} visibleColumns={["error"]} featureOptions={[]} indicatorOptions={[]}
        toolbarActions={<div className="review-chart-nav">
          <div className="review-scope-buttons" role="group" aria-label="Candle type">
            {candleSides.map(value=><button key={value} type="button" aria-pressed={side===value}
              onClick={()=>setSide(value)}>{value[0].toUpperCase()+value.slice(1)}</button>)}
          </div>
          <div className="review-chart-step" role="group" aria-label="Session block">
            <button type="button" className="toolbar-button" aria-label="Previous block" disabled={blockIndex<=0}
              onClick={()=>chooseBlock(blockIndex-1)}><ChevronLeft size={15}/></button>
            <label>Block <select aria-label="Session block" value={blockIndex}
              onChange={e=>chooseBlock(Number(e.target.value))}>
              {blocks.map(([date],index)=><option key={date} value={index}>{date}</option>)}
            </select></label>
            <button type="button" className="toolbar-button" aria-label="Next block" disabled={blockIndex>=blocks.length-1}
              onClick={()=>chooseBlock(blockIndex+1)}><ChevronRight size={15}/></button>
          </div>
          <div className="review-chart-step" role="group" aria-label="Sampled forecast origin">
            <button type="button" className="toolbar-button" aria-label="Previous origin" disabled={!canNavigateOrigins || originIndex<=0}
              onClick={()=>chooseOrigin(String(origins[originIndex-1].path_id))}><ChevronLeft size={15}/></button>
            <label>Saved origin <select aria-label="Sampled origin" value={originId} disabled={!bundle || !origins.length}
              onChange={e=>chooseOrigin(e.target.value)}>
              {!origins.length && <option value="">No saved origins</option>}
              {origins.map((row,index)=><option key={row.path_id} value={String(row.path_id)}>
                {String(row.origin_at).slice(11,19)} · {index+1}/{origins.length}
              </option>)}
            </select></label>
            <button type="button" className="toolbar-button" aria-label="Next origin" disabled={!canNavigateOrigins || originIndex>=origins.length-1}
              onClick={()=>chooseOrigin(String(origins[originIndex+1].path_id))}><ChevronRight size={15}/></button>
          </div>
        </div>}
        reference={reference} payload={payload} loading={origins.length>0 && !request.error && !observed}
        errorMessage={request.error} baseHeight={350} initialFitMode="all_loaded" />
      </Suspense>
      {request.error && <p className="review-empty" role="status">{fallbackPath
        ? "This saved view contains one origin. Load a newer evaluation to navigate between origins."
        : request.error}
        {hasNewEvaluation && ` Load step ${integer(latestSamples.step)} to open this selection.`}</p>}
      {visiblePath?.prediction_saved && <div className="review-table-scroll"><table className="review-table"><thead><tr>
        {["Horizon","Target close (ET)","Actual close $","Forecast open $","Forecast high $","Forecast low $","Forecast close $","Signed close error $"].map(label=><th key={label}>{label}</th>)}
      </tr></thead><tbody>{visiblePath.outcomes.map(row=><tr key={row.horizon}><th>{timeframe} · {row.horizon}</th>
        <td>{row.actual ? clock.format(row.actual.time*1000) : "Unavailable"}</td>
        <td>{number(row.actual?.ohlc[3],4)}</td>
        {[0,1,2,3].map(field=><td key={field}>{number(row.predicted[field],4)}</td>)}
        <td>{number(row.close_error,4)}</td>
      </tr>)}</tbody></table></div>}
    </>}
  </div>;
}
