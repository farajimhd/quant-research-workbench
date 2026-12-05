import { useMemo, useState, type CSSProperties } from "react";
import { CurveChart } from "./Chart";
import { MetricPicker } from "./MetricPicker";
import { DirectionBreakdown } from "./DirectionBreakdown";
import { edgeBps, integer, number, value, useLocal, useRead, movesV1, movesV2, pricesV2,
  type Run, type Report, type Evaluation, type Points, type Detail } from "./data";

export type Bucket = { price: number; move: number };
const PRIMARY_KEYS = ["development/loss", "validation/loss", "train/loss", "train/origins_per_second", "train/learning_rate"];
const DOLLAR_BANDS = ["<−5","−5 to −1","−1 to −.25","−.25 to −.05","−.05 to −.01","−.01 to 0","Exact flat",
  "0 to +.01","+.01 to +.05","+.05 to +.25","+.25 to +1","+1 to +5",">+5"];
const DIRECTION_CLASSES = 3; // The forecast reducer compares down, flat, and up.
const RAW_PRICE_MAE = /^raw_mae\/[^/]+\/(?:trade|bid|ask)_(?:open|high|low|close)$/;
const FORECAST_FRAMES = ["1s", "10s", "1m", "1h", "daily"];
const DIRECTION_CLASSES_KEYS = ["down","flat","up"];

function scoreColor(score: number | undefined, reference: number) {
  if (score === undefined || Math.abs(score-reference) < 1e-9) return "";
  return score > reference ? "review-score-positive" : "review-score-negative";
}

type ValueRange = { min: number; max: number };

function valueRange(values: (number | undefined)[]): ValueRange | undefined {
  const measured = values.filter((value): value is number => value !== undefined && Number.isFinite(value));
  if (measured.length) return { min:Math.min(...measured), max:Math.max(...measured) };
}

function errorColor(error: number | undefined, baseline: number | undefined, range?: ValueRange) {
  if (error === undefined) return {};
  if (baseline !== undefined) return { className:scoreColor(baseline-error,0) };
  if (!range || range.min===range.max) return {};
  return {
    className:"review-error-spectrum",
    style:{ "--review-error-position":`${100*(error-range.min)/(range.max-range.min)}%` } as CSSProperties,
  };
}

function ErrorLegend({ range, unit }: { range?: ValueRange; unit: "$" | "bps" }) {
  if (!range || range.min===range.max) return null;
  const format = (error: number) => unit==="$" ? `$${number(error,4)}` : `${number(error,4)} bps`;
  return <span className="review-spectrum-legend" aria-label="MAE scale for cells without a baseline">
    <span>{format(range.min)}</span><i aria-hidden="true"/><span>{format(range.max)}</span>
  </span>;
}

function pairColor(count: number | undefined, range: ValueRange | undefined) {
  if (!range || count === undefined || count <= 0) return {};
  // A single price/move bucket can hold most observations. Log spacing keeps
  // smaller nonempty buckets distinguishable while displaying the raw counts.
  const position = range.min === range.max ? 50
    : 100 * Math.log(count / range.min) / Math.log(range.max / range.min);
  return {
    className:"review-pair-spectrum",
    style:{ "--review-pair-position":`${position}%` } as CSSProperties,
  };
}

type Census = { available: false } | {
  available: true; origins: number; data_pass: number; counts: number[][][];
  grouping: { slots: string[]; price_edges: number[]; move_edges_bps: number[]; anchor: string };
};

export function TargetDistribution({ base, reports }: { base: string; reports: Evaluation[] }) {
  const [source, setSource] = useLocal("experiment-review:distribution-population","census");
  const [wantedHorizon, setHorizon] = useLocal("experiment-review:distribution-horizon","1s/h01");
  const [grouping, setGrouping] = useLocal("experiment-review:distribution-moves","absolute");
  const [measure, setMeasure] = useLocal("experiment-review:distribution-measure","pairs");
  const censusRead = useRead<Census>(base + "/training-distribution");
  const census = censusRead.data?.available ? censusRead.data : undefined;
  const evaluation = reports.find(report => report.scope === source);
  // The report list already tracks the latest step. Fetch the full report
  // only when the selected evaluation changes.
  const evaluationRead = useRead<Report>(evaluation
    ? base + "/report?name=" + encodeURIComponent(evaluation.id) + "&step=" + (evaluation.step ?? "") : null);
  const report = evaluationRead.data;
  const full = !evaluation;
  const slots = full ? census?.grouping.slots ?? [] : Object.keys(report ?? {}).flatMap(key => {
    const match = key.match(/^([^/]+\/h[0-9]+)\/trade\/fine_move_v2\/-1\/0\/count$/);
    return match ? [match[1]] : [];
  });
  const horizon = slots.includes(wantedHorizon) ? wantedHorizon : slots[0] ?? "";
  const edges = full ? census?.grouping.move_edges_bps ?? [] : edgeBps.slice(1);
  const priceEdges = census?.grouping.price_edges ?? [];
  const prices = full ? priceEdges.map((edge,i) => i ? `$${priceEdges[i-1]}–${edge}` : `<$${edge}`)
    .concat(priceEdges.length ? `$${priceEdges.at(-1)}+` : []) : pricesV2;
  const center = edges.length + 1;
  const signed = [`<−${edges.at(-1)}`, ...edges.map((edge,i)=>`−${edge} to −${edges[i-1] ?? 0}`).reverse(),
    "Exact flat", ...edges.map((edge,i)=>`+${edges[i-1] ?? 0} to +${edge}`), `>+${edges.at(-1)}`];
  const groups: [string, number[]][] = [];
  if (grouping === "signed") {
    signed.forEach((label,index)=>groups.push([label,[index]]));
  } else if (edges.length) {
    const preferred = [5,25,50,100].filter(edge => edges.includes(edge));
    const cutoffs = preferred.length ? preferred : [edges[0]];
    cutoffs.forEach((edge,i) => groups.push([`${i ? ">" + cutoffs[i-1] : 0}–${edge}`, []]));
    groups.push([`>${cutoffs.at(-1)}`, []]);
    signed.forEach((_,index) => {
      const distance = Math.abs(index-center);
      const upper = distance ? edges[distance-1] ?? Infinity : 0;
      const group = cutoffs.findIndex(edge => upper <= edge);
      groups[group < 0 ? groups.length-1 : group][1].push(index);
    });
  }
  const bands = full ? census?.counts[slots.indexOf(horizon)] : horizon ? prices.map((_,price) =>
    signed.map((_,move) => value(report, `${horizon}/trade/fine_move_v2/${price}/${move}/count`) ?? 0)) : undefined;
  const sum = (values: number[]) => values.reduce((total,count) => total+count,0);
  const totals = bands?.map(sum) ?? [];
  const counts = groups.map(([,indices]) => bands?.map(band => sum(indices.map(index => band[index]))) ?? []);
  const range = valueRange(counts.flat().filter(count=>count>0));
  const problem = full ? censusRead.error : evaluationRead.error;
  return <>
    <div className="review-panel-controls">
      <label>Population <select value={full ? "census" : source} onChange={event=>setSource(event.target.value)}>
        <option value="census">Full training census</option>
        {["training","development","validation"].map(scope => {
          const latest = reports.find(item=>item.scope===scope);
          return <option key={scope} disabled={!latest} value={scope}>
            {scope==="training" ? "Training sample" : scope==="development" ? "Development" : "Validation"}
          </option>;
        })}
      </select></label>
      <label>Distribution horizon <select value={horizon} disabled={!slots.length} onChange={event=>setHorizon(event.target.value)}>
        {slots.map(slot=><option key={slot}>{slot}</option>)}
      </select></label>
      <label>Moves <select value={grouping} onChange={event=>setGrouping(event.target.value)}>
        <option value="absolute">Absolute size</option><option value="signed">Signed bins</option>
      </select></label>
      <label>Display <select value={measure} onChange={event=>setMeasure(event.target.value)}>
        <option value="pairs">Pairs</option><option value="share">% within price band</option>
      </select></label>
    </div>
    {bands ? <>
      <div className="review-evidence">
        <span>{full ? "Eligible training origins" : "Evaluation origins"} <b>{integer(full ? census?.origins : value(report,"origins"))}</b></span>
        <span>Valid pairs at {horizon} <b>{integer(sum(totals))}</b></span>
        <span>{full ? "Counted once · pass " + integer(census?.data_pass) : "Step " + integer(value(report,"step"))}</span>
      </div>
      <div className="review-table-scroll" tabIndex={0} role="region" aria-label="Price and target move counts">
        <table className="review-table review-distribution-table"><thead><tr>
          <th scope="col">Starting price</th><th scope="col">Pairs</th>
          {groups.map(([label])=><th scope="col" key={label}>{label}</th>)}
        </tr></thead><tbody>{prices.map((price,i)=><tr key={price}>
          <th scope="row">{price}</th><td>{integer(totals[i])}</td>
          {groups.map(([label],j) => {
            const count = counts[j][i];
            const share = totals[i] ? 100*count/totals[i] : undefined;
            return <td key={label} {...pairColor(count,range)} title={`${integer(count)} pairs · ${number(share,4)}% of band`}>
              {measure==="pairs" ? integer(count) : share===undefined ? "—" : `${number(share,4)}%`}
            </td>;
          })}
        </tr>)}</tbody></table>
      </div>
      <p className="review-muted">Moves in bps from the last valid trade close at the forecast origin.
        {grouping==="absolute" ? " The first group includes exact flats." : " Exact flats have their own column."}
        {" "}Colors show pair counts on a logarithmic scale.</p>
    </> : <p className="review-empty" role="status">{problem ?? (full
      ? censusRead.data ? "This run has no saved full training census." : "Reading the training census…"
      : report ? "This evaluation has no signed-bps counts." : "Reading evaluation counts…")}</p>}
  </>;
}

function maeSkill(error?: number, baseline?: number) {
  return error!==undefined && baseline ? 100*(1-error/baseline) : undefined;
}

function percent(measure?: number) {
  return measure===undefined ? "—" : `${number(measure)}%`;
}

function SignedMoveMetrics({ report, horizon, fine }: {report?: Report; horizon: string; fine: boolean}) {
  const center = (movesV2.length-1)/2;
  const cutoff = edgeBps.indexOf(50);
  const bins = movesV2.map((label,index)=>({
    label, count:value(report,`${horizon}/trade/fine_move_v2/-1/${index}/count`),
    measure:(metric: string)=>value(report,`${horizon}/trade/fine_move_v2/-1/${index}/${metric}`),
  }));
  const total = bins.reduce((sum,bin)=>sum+(bin.count ?? 0),0);
  const groups = fine ? bins.map(bin=>({label:bin.label, bins:[bin]})) : [
    {label:"Down >50 bps",bins:bins.slice(0,center-cutoff)},
    {label:"Down ≤50 bps",bins:bins.slice(center-cutoff,center)},
    {label:"Exact flat",bins:bins.slice(center,center+1)},
    {label:"Up ≤50 bps",bins:bins.slice(center+1,center+cutoff+1)},
    {label:"Up >50 bps",bins:bins.slice(center+cutoff+1)},
  ];
  const pool = (group: typeof bins, key: string) => {
    const measured = group.filter(bin=>bin.count);
    if (!measured.length || measured.some(bin=>bin.measure(key)===undefined)) return undefined;
    const count = measured.reduce((sum,bin)=>sum+bin.count!,0);
    return measured.reduce((sum,bin)=>sum+bin.count!*bin.measure(key)!,0)/count;
  };
  return <>
    <div className="review-table-scroll"><table className="review-table">
      <caption>{fine ? "Fine signed trade moves" : "Trade move summary"} · {horizon}</caption>
      <thead><tr>{["Actual move (bps)","Pairs","Share %","Dir %","MAE $","Baseline $","Skill %","Bias $",
        ...(fine ? ["P90 ≥$"] : [])].map(label=><th key={label} scope="col">{label}</th>)}</tr></thead>
      <tbody>{groups.map(group=>{
        const pairs = group.bins.reduce((sum,bin)=>sum+(bin.count ?? 0),0);
        const error = pool(group.bins,"close_mae"), baseline = pool(group.bins,"persistence_close_mae");
        const skill = maeSkill(error,baseline);
        const direction = pool(group.bins,"direction_accuracy_pct");
        return <tr key={group.label}><th scope="row">{group.label}</th><td>{integer(pairs)}</td>
          <td>{number(total ? pairs/total*100 : undefined,2)}</td>
          <td className={scoreColor(direction,group.label==="Exact flat" ? 100/3 : 50)}>{number(direction,2)}</td>
          <td {...errorColor(error,baseline)}>{number(error,4)}</td><td>{number(baseline,4)}</td>
          <td className={scoreColor(skill,0)}>{number(skill,2)}</td><td>{number(pool(group.bins,"signed_error"),4)}</td>
          {fine && <td>{number(group.bins[0].measure("p90_lower"),4)}</td>}
        </tr>;
      })}</tbody>
    </table></div>
    {fine && <div className="review-evidence">
      <span>Exact flats <b>{integer(bins[center].measure("exact_flat_count"))}</b></span>
      <span>Exact-flat hit <b>{percent(bins[center].measure("direction_accuracy_pct"))}</b></span>
      <span>False near-flat <b>{percent(pool(bins.filter((_,i)=>Math.abs(i-center)>1),"predicted_near_flat_pct"))}</b></span>
    </div>}
    <p className="review-muted">Skill = 100 × (1 − model MAE ÷ last-close MAE). Bias is forecast close minus actual close.
      {fine && " P90 is a lower bound from the error histogram. False near-flat measures forecasts within ±1 bp on actual moves outside that band."}</p>
  </>;
}

function ForecastPerformance({report,horizons}: {report?: Report; horizons: string[]}) {
  const columns = ["Horizon","Pairs","Trade MAE $","Last-close MAE $","Skill %","Origin dir %","Candle dir %",
    "Path dir %","Bid MAE $","Bid dir %","Ask MAE $","Ask dir %","Volume MAE","Trade count MAE","Bid size MAE","Ask size MAE"];
  const signedColumns = ["Horizon","Up hit %","Down hit %","Small dir %","Small skill %","Exact-flat MAE $",
    ">50 bps dir %",">50 bps MAE $",">50 bps base $",">50 bps skill %"];
  return <>
    <div className="review-table-scroll" tabIndex={0} role="region" aria-label="Forecast performance by horizon">
      <table className="review-table"><thead><tr>{columns.map(name=><th key={name} scope="col">{name}</th>)}</tr></thead>
        <tbody>{horizons.map(horizon=>{
          const metric = (key: string)=>value(report,`${horizon}/${key}`);
          const direction = (streamMode: string)=>{
            const score = metric(streamMode+"/balanced_accuracy_pct");
            const counts = DIRECTION_CLASSES_KEYS.map(kind=>metric(streamMode+"/"+kind+"_count") ?? 0);
            const classes = counts.filter(count=>count>0).length;
            return <td className={scoreColor(score,counts[1] && classes ? 100/classes : 0)}>{number(score,2)}</td>;
          };
          const close = (stream: string)=>{
            const mae = metric(stream+"/comparable_close_mae"), baseline = metric(stream+"/persistence_close_mae");
            return <td {...errorColor(mae,baseline)}>{number(mae,4)}</td>;
          };
          const last = metric("trade/persistence_close_mae");
          const skill = maeSkill(metric("trade/comparable_close_mae"),last);
          const pairs = DIRECTION_CLASSES_KEYS.map(kind=>metric("trade/from_last/"+kind+"_count"));
          return <tr key={horizon}><th scope="row">{horizon}</th>
            <td>{integer(pairs.every(n=>n===undefined) ? undefined : pairs.reduce<number>((sum,n)=>sum+(n ?? 0),0))}</td>
            {close("trade")}<td>{number(last,4)}</td><td className={scoreColor(skill,0)}>{number(skill,2)}</td>
            {direction("trade/from_last")}{direction("trade/candle")}{direction("trade/path")}
            {close("bid")}{direction("bid/from_last")}{close("ask")}{direction("ask/from_last")}
            {["trade_size","trade_count","bid_size","ask_size"].map(key=><td key={key}>{number(metric(key+"/mae"),4)}</td>)}
          </tr>;
        })}</tbody>
      </table>
    </div>
    <p className="review-muted">Origin direction compares each close to the last observed close. Candle direction compares close to open.
      Path direction compares consecutive closes from the origin onward. Direction scores average recall across the observed classes.</p>
    <div className="review-table-scroll" tabIndex={0} role="region" aria-label="Forecast performance by move size">
      <table className="review-table"><caption>Trade direction and error by move size</caption>
        <thead><tr>{signedColumns.map(label=><th key={label} scope="col">{label}</th>)}</tr></thead>
        <tbody>{horizons.map(horizon=>{
          const trade = `${horizon}/trade/`;
          const average = (group: string, keys: string[], field: string, balanced = false)=>{
            let sum = 0, weight = 0;
            for (const key of keys) {
              const prefix = trade+group+"/"+key+"/";
              const n = value(report,prefix+"count"), metric = value(report,prefix+field);
              if (!n) continue;
              if (metric===undefined) return undefined;
              sum += metric*(balanced ? 1 : n);
              weight += balanced ? 1 : n;
            }
            return weight ? sum/weight : undefined;
          };
          const signed = (keys: string[], field: string, balanced = false)=>average("signed_move",keys,field,balanced);
          const large = (field: string)=>average("abs_move_pct",["05_1","1_2","gt_2"],field);
          const direction = "direction_accuracy_pct", mae = "close_mae", baseline = "persistence_close_mae";
          const small = ["up_small","down_small"];
          const largeSkill = maeSkill(large(mae),large(baseline)), smallSkill = maeSkill(signed(small,mae),signed(small,baseline));
          const hit = (pct?: number)=><td className={scoreColor(pct,50)}>{number(pct,2)}</td>;
          return <tr key={horizon}><th scope="row">{horizon}</th>
            {hit(signed(["up_small","up_large"],direction))}{hit(signed(["down_small","down_large"],direction))}
            {hit(signed(small,direction,true))}<td className={scoreColor(smallSkill,0)}>{number(smallSkill,2)}</td>
            <td>{number(signed(["flat"],mae),4)}</td>
            {hit(large(direction))}<td {...errorColor(large(mae),large(baseline))}>{number(large(mae),4)}</td>
            <td>{number(large(baseline),4)}</td><td className={scoreColor(largeSkill,0)}>{number(largeSkill,2)}</td>
          </tr>;
        })}</tbody>
      </table>
    </div>
    <p className="review-muted">Small direction averages up and down recall for non-flat moves up to 50 bps.</p>
  </>;
}

export function Curves({ base, theme, select }: { base: string; theme: string; select?: (step: number) => void }) {
  const metrics = useRead<string[]>(base ? base + "/metrics" : null, 6000);
  const keys = metrics.data ?? [];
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
    <div className="review-panel-controls">
      <MetricPicker keys={keys} selected={key} onSelect={setRequested}
        emptyLabel={metrics.error ? "Metrics unavailable" : metrics.data ? "No saved metrics" : "Loading metrics…"}/>
      <span className="review-muted">{key.includes("/loss_base/")
        ? "Timeframe loss · weighted price, activity and coordinate terms"
        : "Optimizer step · click a point to select the nearest saved evaluation"}</span>
    </div>
    {selected.error && <p role="status" className="review-muted">{selected.error}</p>}
    <CurveChart curves={curves} theme={theme} select={select} />
    <div className="review-legend">{curves.filter(c => c.points.length).map(c =>
      <span key={c.label}><i style={{ background: `var(${c.color})` }} />{c.label}</span>)}</div>
  </div>;
}

function ForecastDiagnostics({ report, horizon }: { report?: Report; horizon: string }) {
  const direction = (stream: string, key: string) => value(report, `${horizon}/${stream}/from_last_1bp/${key}`);
  const directionKeys = ["down_recall_pct", "flat_recall_pct", "up_recall_pct",
    "balanced_accuracy_pct", "predicted_flat_pct"];
  const haveDirection = direction("trade","accuracy_pct") !== undefined;
  const haveLoss = FORECAST_FRAMES.some(frame => value(report, `loss_base/${frame}`) !== undefined);
  return <div className="review-table-scroll">
    {haveDirection && <table className="review-table">
      <caption>Direction vs last close · moves within ±1 bp are flat</caption>
      <thead><tr>{["Stream","Pairs","Down recall %","Flat recall %","Up recall %",
        "Balanced %","Forecast flat %"].map(name => <th key={name} scope="col">{name}</th>)}</tr></thead>
      <tbody>{["trade","bid","ask"].map(stream => <tr key={stream}>
        <th scope="row">{stream}</th>
        <td>{integer(["down","flat","up"].reduce((total, kind) => total + (direction(stream, kind+"_count") ?? 0),0))}</td>
        {directionKeys.map(key => <td key={key}>{number(direction(stream,key),2)}</td>)}
      </tr>)}</tbody>
    </table>}
    {haveLoss && <table className="review-table">
      <caption>Base loss by timeframe · weighted price, activity and coordinate terms</caption>
      <thead><tr><th scope="col">Timeframe</th>{FORECAST_FRAMES.map(frame => <th key={frame} scope="col">{frame}</th>)}</tr></thead>
      <tbody><tr><th scope="row">Base loss</th>{FORECAST_FRAMES.map(frame =>
        <td key={frame}>{number(value(report, `loss_base/${frame}`),4)}</td>)}</tr></tbody>
    </table>}
    {!haveDirection && !haveLoss && <p className="review-empty">This evaluation predates timeframe diagnostics.</p>}
  </div>;
}

export function Breakdown({ report, selected, onSelect, bucket, setBucket, reports, horizon, setHorizon, reportId, unit }:
  { report?: Report; selected?: Evaluation; onSelect: (id: string) => void; bucket: Bucket | null;
    setBucket: (b: Bucket | null) => void; reports: Evaluation[]; horizon: string; setHorizon: (h: string) => void;
    reportId: string; unit?: Run["progress_unit"] }) {
  const [metric, setMetric] = useLocal("experiment-review:breakdown-metric","skill");
  const [view, setView] = useLocal("experiment-review:breakdown-view","heatmap");
  const [metricFilter,setMetricFilter] = useState("");
  const barReport = unit === "bars" || report?.progress_unit === "bars";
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
  const visibleView = v2 ? view : "heatmap";
  const classification = v2 && visibleView==="heatmap" && metric==="direction-1bp";
  const cellPrefixes = visibleView==="dollars" ? DOLLAR_BANDS.map((_,i)=>base+`dollar_move/${i}/`)
    : visibleView==="prices" ? prices.map((_,i)=>base+`price_summary/${i}/`)
    : moves.flatMap((_,move)=>prices.map((_,price)=>base+`${stem}/${price}/${move}/`));
  const range = valueRange(cellPrefixes.map(prefix=>value(report,prefix+"close_mae")));
  const bpsRange = visibleView==="prices" ? valueRange(cellPrefixes.map(prefix=>value(report,prefix+"mae_bps"))) : undefined;
  const pairRange = visibleView==="heatmap" && metric==="count"
    ? valueRange(cellPrefixes.map(prefix=>value(report,prefix+"count")).filter(count=>count!==undefined && count>0))
    : undefined;
  const pricePairs = visibleView==="prices"
    ? cellPrefixes.reduce((sum,prefix)=>sum+(value(report,prefix+"count") ?? 0),0) : 0;
  const lacksBaseline = (field: string, reference: string) => cellPrefixes.some(prefix=>
    value(report,prefix+field)!==undefined && value(report,prefix+reference)===undefined);
  const directionThreshold = 100/DIRECTION_CLASSES;
  const showDirection = visibleView==="dollars" || (visibleView==="heatmap" && metric==="direction_accuracy_pct");
  const showError = visibleView==="dollars" || visibleView==="prices"
    || (visibleView==="heatmap" && metric==="close_mae");
  const scalarRows = horizons.length ? [] : Object.entries(report ?? {})
    .filter((entry): entry is [string,number]=>typeof entry[1]==="number" && entry[0]!=="step");
  const shownScalars = barReport ? scalarRows.filter(([key])=>key.toLowerCase().includes(metricFilter.trim().toLowerCase()))
    : scalarRows.slice(0,100);
  const rawPriceRange = valueRange(scalarRows.filter(([key])=>RAW_PRICE_MAE.test(key)).map(([,error])=>error));
  if (barReport && !report) {
    return <p className="review-empty">Reconstruction metrics will appear after the first evaluation.</p>;
  }
  return <>
    <div className="review-panel-controls">
      <label>Evaluation <select aria-label="Evaluation" value={reportId} onChange={e => onSelect(e.target.value)}>
        {reports.map(r => <option key={r.id} value={r.id}>{r.scope} · {integer(r.step)} · {r.id.replace(".json","")}</option>)}
      </select></label>
      {barReport && <label>Filter metrics <input type="search" value={metricFilter}
        onChange={e=>setMetricFilter(e.target.value)} placeholder="Timeframe or metric"/></label>}
      {!barReport && <label>Horizon <select aria-label="Horizon" value={horizon} onChange={e => setHorizon(e.target.value)}>
        {[...new Set([horizon,...horizons])].map(k => <option key={k}>{k}</option>)}</select></label>}
      {!barReport && visibleView==="heatmap" && <label>Show <select aria-label="Displayed metric" value={metric} onChange={e => setMetric(e.target.value)}>
        <option value="skill">MAE skill (%)</option>
        {v2 && <option value="direction-1bp">Direction classification (±1 bp)</option>}
        <option value="direction_accuracy_pct">{v2 ? "Exact-sign hit (%)" : "Direction hit (%)"}</option>
        <option value="close_mae">MAE ($)</option><option value="count">Pairs</option>
      </select></label>}
      {v2 && <label>View <select aria-label="View" value={view} onChange={e=>setView(e.target.value)}>
        <option value="heatmap">Price × bps</option><option value="dollars">Dollar moves</option>
        <option value="prices">Price summary</option><option value="performance">Forecast performance</option>
        <option value="moves">Signed move summary</option><option value="fine">Fine signed moves</option>
        <option value="diagnostics">Timeframe diagnostics</option></select></label>}
    </div>
    <div className="review-evidence">
      <span>Step <b>{integer(selected?.step)}</b></span><span>{barReport?"Bars":"Origins"} <b>{integer(selected?.origins)}</b></span>
      {barReport ? <span>Metrics <b>{integer(shownScalars.length)} of {integer(scalarRows.length)}</b></span> : <>
        <span>Sessions <b>{integer(selected?.sessions)}</b></span>
        <span>Loss <b>{number(selected?.loss,4)}</b></span>
        <span>Eval speed <b>{number(value(report,"origins_per_second"),0)}</b> origins/s</span>
        <span>Nonfinite <b>{integer(value(report,"nonfinite"))}</b></span>
        <span>Model MAE <b {...errorColor(mae,baseline)}>{mae===undefined ? "—" : `$${number(mae,4)}`}</b></span>
        <span>Last-close MAE <b>{baseline===undefined ? "—" : `$${number(baseline,4)}`}</b></span>
      </>}
    </div>
    {pairRange && <div className="review-breakdown-key">
      {pairRange.min===pairRange.max ? <span>Nonempty buckets · {integer(pairRange.min)} pairs each</span>
        : <span className="review-spectrum-legend review-pair-legend">
          <span>Pairs · logarithmic scale</span><span>{integer(pairRange.min)}</span>
          <i aria-hidden="true"/><span>{integer(pairRange.max)}</span>
        </span>}
    </div>}
    {horizons.length>0 && (showDirection || showError || metric==="skill" && visibleView==="heatmap") &&
      <div className="review-breakdown-key">
        {showDirection && <span>{v2 ? "Exact sign · only zero is flat"
          : "Direction · down, flat, up · green above 33⅓%, red below"}</span>}
        {showError && <>
          <span>MAE · green below last-close MAE, red above</span>
          {(lacksBaseline("close_mae","persistence_close_mae") || lacksBaseline("mae_bps","baseline_bps")) &&
            <span className="review-spectrum-legend">Without a baseline
              {lacksBaseline("close_mae","persistence_close_mae") && <ErrorLegend range={range} unit="$"/>}
              {lacksBaseline("mae_bps","baseline_bps") && <ErrorLegend range={bpsRange} unit="bps"/>}
            </span>}
        </>}
        {metric==="skill" && visibleView==="heatmap" && <span>Skill · <strong>0%</strong> ties last close</span>}
      </div>}
    {visibleView==="diagnostics" ? <ForecastDiagnostics report={report} horizon={horizon}/>
    : visibleView==="performance" ? <ForecastPerformance report={report} horizons={horizons}/>
    : visibleView==="moves" || visibleView==="fine" ? <SignedMoveMetrics report={report} horizon={horizon} fine={visibleView==="fine"}/>
    : !horizons.length ? (report ? <>
      {(rawPriceRange || scalarRows.some(([key])=>key.endsWith("/moving_direction_pct"))) &&
        <div className="review-breakdown-key">
          {scalarRows.some(([key])=>key.endsWith("/moving_direction_pct")) && <span>Moving direction · <strong>50%</strong> reference</span>}
          {rawPriceRange && <span className="review-spectrum-legend">Raw price MAE <ErrorLegend range={rawPriceRange} unit="$"/></span>}
        </div>}
      <div className="review-table-scroll"><table className="review-table"><thead><tr>
        <th>Evaluation metric</th><th>Value</th></tr></thead><tbody>{shownScalars.map(([key,v])=><tr key={key}>
          <th>{key}</th><td {...(RAW_PRICE_MAE.test(key) ? errorColor(v,undefined,rawPriceRange)
            : {className:key.endsWith("/moving_direction_pct") ? scoreColor(v,50) : undefined})}>
            {number(v,5)}</td></tr>)}</tbody></table></div>
      </>
      : <p className="review-empty">No saved evaluation is available for this run.</p>)
    : visibleView==="dollars" ? <div className="review-table-scroll"><table className="review-table"><thead><tr>
      <th>Actual move ($)</th><th>Pairs</th><th>Direction %</th><th>MAE $</th><th>Baseline $</th><th>Skill %</th></tr></thead>
      <tbody>{DOLLAR_BANDS.map((label,i) => {
        const prefix=cellPrefixes[i];
        const direction = value(report,prefix+"direction_accuracy_pct");
        const error = value(report,prefix+"close_mae"), ref = value(report,prefix+"persistence_close_mae");
        const skill = maeSkill(error,ref);
        return <tr key={label}><th>{label}</th><td>{integer(value(report,prefix+"count"))}</td>
          <td>{number(direction,1)}</td>
          <td {...errorColor(error,ref,range)}>{number(error,4)}</td><td>{number(ref,4)}</td>
          <td className={scoreColor(skill,0)}>{number(skill,2)}</td></tr>;
      })}</tbody></table></div>
    : visibleView==="prices" ? <div className="review-table-scroll"><table className="review-table"><thead><tr>
      <th>Starting price</th><th>Pairs</th><th>Pair share %</th><th>MAE $</th><th>Base $</th>
      <th>MAE bps</th><th>Base bps</th><th>Skill %</th><th>Dollar error %</th>
    </tr></thead><tbody>{prices.map((price,i)=>{
      const prefix=cellPrefixes[i];
      const error=value(report,prefix+"close_mae"), ref=value(report,prefix+"persistence_close_mae");
      const bps=value(report,prefix+"mae_bps"), bpsRef=value(report,prefix+"baseline_bps");
      const share=value(report,prefix+"error_share_pct");
      const pairs=value(report,prefix+"count");
      const skill=maeSkill(error,ref);
      return <tr key={price}><th>{price}</th><td>{integer(pairs)}</td>
        <td>{number(pairs!==undefined && pricePairs ? 100*pairs/pricePairs : undefined,2)}</td>
        <td {...errorColor(error,ref,range)}>{number(error,4)}</td><td>{number(ref,4)}</td>
        <td {...errorColor(bps,bpsRef,bpsRange)}>{number(bps,4)}</td><td>{number(bpsRef,4)}</td>
        <td className={scoreColor(skill,0)}>{number(skill,2)}</td>
        <td className={share===undefined ? undefined : "review-error-share"}
          style={{"--review-error-position":`${share ?? 0}%`} as CSSProperties}
          title="Share of total absolute dollar error">{number(share,1)}</td></tr>;
    })}</tbody></table></div>
    : classification ? <DirectionBreakdown report={report} horizon={horizon} bucket={bucket} setBucket={setBucket}/>
    : <div className="review-table-scroll"><table className="review-table review-heatmap">
      <thead><tr><th>Actual move (bps)</th>{prices.map(p => <th key={p}>{p}</th>)}</tr></thead>
      <tbody>{moves.map((m, move) => <tr key={m}><th>{m}</th>{prices.map((p, price) => {
        const prefix = base+`${stem}/${price}/${move}/`;
        const n = value(report,prefix+"count");
        const err = value(report,prefix+"close_mae"), ref = value(report,prefix+"persistence_close_mae");
        const score = ref && err !== undefined ? 100*(1-err/ref) : undefined;
        const shown = metric === "skill" ? score : value(report,prefix+metric);
        const picked = bucket?.move === move && bucket.price === price;
        const color = metric==="count" ? pairColor(n,pairRange)
          : metric==="close_mae" ? errorColor(shown,ref,range)
          : { className:metric==="skill" ? scoreColor(shown,0)
            : metric==="direction_accuracy_pct" && !v2 ? scoreColor(shown,directionThreshold) : undefined };
        return <td key={p} {...color}>
          <button type="button" disabled={!n} aria-pressed={picked} onClick={() => setBucket(picked ? null : { price,move })}
            title={`${p} · ${m} bps · ${integer(n)} pairs${score===undefined?"":` · ${number(score,1)}% skill`}`}>{number(shown,metric==="count"?0:metric==="close_mae"?4:1)}</button>
        </td>;
      })}</tr>)}</tbody></table></div>}
    {!barReport && !classification && <p className="review-muted">{visibleView==="diagnostics"
      ? "Recall is the share of each actual move class that the forecast correctly identifies."
      : v2 ? "Exact flat is separate from nonzero moves inside 1 bp." : "Legacy buckets are displayed in bps. The center includes moves within ±1 bp."}
      {bucket && ` Selected · ${prices[bucket.price] ?? "—"} · ${moves[bucket.move] ?? "—"} bps.`}</p>}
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
  const activity=useRead<[number, number, number | null, number | null, number | null][]>(
    run.family==="BarGPT" && run.progress_unit==="origins" ? base+"/training-activity" : null, 4000).data;
  const [selected,setSelected]=useLocal("experiment-review:log-field","");
  const key=keys.includes(selected)?selected:keys.includes("train/loss")?"train/loss":keys[0];
  const rows=useRead<Points>(key ? base+"/recent?key="+encodeURIComponent(key) : null,4000).data ?? [];
  const percent = run.journal_bytes ? 100*run.indexed/run.journal_bytes : 0;
  return <><dl className="review-facts">
    <dt>Run</dt><dd>{run.name}</dd><dt>Stage</dt><dd>{run.stage ?? run.state}</dd>
    <dt>Journal indexed</dt><dd>{number(percent,1)}% · {number(run.indexed/1e6,1)} MB</dd>
    <dt>Malformed records</dt><dd>{integer(run.rejected)}</dd><dt>Code revision</dt><dd className="review-mono">{run.revision ?? "—"}</dd>
    <dt>Dataset SHA-256</dt><dd className="review-mono">{run.dataset ?? "—"}</dd>
  </dl>{!!activity?.length && <div className="review-table-scroll"><table className="review-table">
    <caption>Recent optimizer updates</caption><thead><tr>
      {["Step","Loss","Origins/s","Learning rate","Origins processed"].map(label=><th scope="col" key={label}>{label}</th>)}
    </tr></thead><tbody>{activity.map(([step,loss,rate,lr,origins])=><tr key={step}>
      <th scope="row">{integer(step)}</th><td>{number(loss,4)}</td><td>{number(rate,0)}</td>
      <td>{lr==null ? "—" : lr.toExponential(2)}</td><td>{integer(origins)}</td>
    </tr>)}</tbody>
  </table></div>}<div className="review-panel-controls review-log-controls"><label>Journal field <select aria-label="Journal field" value={key ?? ""}
    onChange={e=>setSelected(e.target.value)}>{keys.map(k=><option key={k}>{k}</option>)}</select></label>
    <span className="review-muted">Latest 100 indexed points</span>
  </div><div className="review-table-scroll"><table className="review-table"><thead><tr><th>Step</th><th>Value</th></tr></thead>
    <tbody>{rows.map(([step,val])=><tr key={step}><th>{integer(step)}</th><td>{number(val,6)}</td></tr>)}</tbody>
  </table></div></>;
}
