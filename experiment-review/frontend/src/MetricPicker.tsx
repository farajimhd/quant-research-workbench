import { useId, useMemo, useRef, useState } from "react";
import { ChartNoAxesCombined, Check, ChevronDown, ChevronRight, Folder, FolderOpen, Search, X } from "lucide-react";

const SCOPES: Record<string, string> = {
  train: "Training", training: "Training", development: "Development",
  validation: "Validation", training_sample: "Training sample",
};
const LABELS: Record<string, string> = {
  loss: "Total loss", loss_base: "Loss by timeframe", batch_loss: "Batch loss",
  forming_loss: "Forming candle loss", cross_timeframe_loss: "Cross-timeframe loss",
  learning_rate: "Learning rate", origins_per_second: "Origins per second",
  bars_per_second: "Bars per second", comparable_close_mae: "Close MAE ($)",
  persistence_close_mae: "Last-close baseline MAE ($)", raw_mae: "Raw MAE",
  price_mape_pct: "Price MAPE (%)", direction_accuracy_pct: "Directional accuracy (%)",
  balanced_accuracy_pct: "Balanced directional accuracy (%)", from_last: "Direction from last close",
  from_last_1bp: "Direction from last close (±1 bp)", down_recall_pct: "Down recall (%)",
  up_recall_pct: "Up recall (%)", flat_recall_pct: "Flat recall (%)", nonfinite: "Nonfinite values",
  abs_move_pct: "Absolute move bands", signed_move: "Signed move groups",
  price_band: "Starting price bands", fine_move_v2: "Fine signed moves", ohlc: "OHLC",
};
const GROUP_ORDER = ["Training", "Development", "Validation", "Training sample", "Other", "Loss",
  "Next candles", "Forming candles", "Cross-timeframe consistency", "Reconstruction",
  "Optimization", "Throughput and coverage", "Other metrics", "100ms", "1s", "10s", "1m", "1h", "Daily",
  "Trade", "Bid", "Ask"];
const FRAME = /^(?:\d+(?:ms|s|m|h)|daily)$/;
const HORIZON = /^h(\d+)$/;
const LEAD = /^lead([1-5])$/;
const order = new Map(GROUP_ORDER.map((name, index) => [name,index]));

function label(part: string) {
  if (part === "daily") return "Daily";
  if (FRAME.test(part)) return part;
  const horizon = part.match(HORIZON);
  if (horizon) return `Candle ${Number(horizon[1])}`;
  const lead = part.match(LEAD);
  if (lead) {
    const high = Number(lead[1])*20;
    return `${high-20}–${high}% time left`;
  }
  if (Object.hasOwn(LABELS, part)) return LABELS[part];
  const words = part.replace(/_/g, " ").replace(/\bmae\b/gi, "MAE").replace(/\bpct\b/g, "(%)");
  return words.charAt(0).toUpperCase()+words.slice(1);
}

function metricPath(key: string) {
  const parts = key.split("/");
  const scope = Object.hasOwn(SCOPES, parts[0]) ? SCOPES[parts.shift()!] : "Other";
  const first = parts[0];
  const path = parts.map(label);
  const group = first === "forming" ? "Forming candles"
    : FRAME.test(first) ? "Next candles"
    : first === "cross_timeframe" ? "Cross-timeframe consistency"
    : /(^loss|_loss$)/.test(first) ? "Loss"
    : /^(raw_mae|price_mape_pct|reconstruction)/.test(first) ? "Reconstruction"
    : /^(learning_rate|grad|optimizer)/.test(first) ? "Optimization"
    : /^(origins|windows|bars|seconds|gpu|nonfinite|missing|sessions|evidence|throughput|context|reused|distinct|pass)/.test(first)
      ? "Throughput and coverage" : "Other metrics";
  if (first === "forming" || first === "cross_timeframe") path.shift();
  if (first === "forming" && LEAD.test(parts[2]) && /^(trade|bid|ask)$/.test(parts[3])) {
    // Keep quote sides together while browsing their lead-time bands.
    [path[1],path[2]] = [path[2],path[1]];
  }
  if (first === "loss_base") return [scope,group,"By timeframe",...path.slice(1)];
  if (first?.startsWith("loss_")) return [scope,group,"Components",label(first.slice(5)),...path.slice(1)];
  return [scope,group,...(path.length ? path : [label(key)])];
}

type Metric = { key: string; name: string; folders: string[]; search: string };
type FolderNode = { id: string; name: string; count: number; children: Map<string, FolderNode>; metrics: Metric[] };

function organize(metrics: Metric[]) {
  const root: FolderNode = { id:"", name:"", count:0, children:new Map(), metrics:[] };
  for (const metric of metrics) {
    let node = root;
    for (const name of metric.folders) {
      if (!node.children.has(name)) {
        node.children.set(name,{ id:node.id+"/"+name, name, count:0, children:new Map(), metrics:[] });
      }
      node = node.children.get(name)!;
      node.count++;
    }
    node.metrics.push(metric);
  }
  return root;
}

function compare(a: string, b: string) {
  return (order.get(a) ?? order.size) - (order.get(b) ?? order.size) || a.localeCompare(b,undefined,{numeric:true});
}

function MetricBranches({ node, selected, expanded, toggle, choose }: {
  node: FolderNode; selected: string; expanded: (id: string) => boolean;
  toggle: (id: string) => void; choose: (key: string) => void;
}) {
  return <ul className="review-metric-branches">
    {[...node.children.values()].sort((a,b)=>compare(a.name,b.name)).map(folder=>{
      const open = expanded(folder.id);
      const Icon = open ? FolderOpen : Folder;
      const Chevron = open ? ChevronDown : ChevronRight;
      return <li key={folder.id}>
        <button type="button" className="review-metric-folder" aria-expanded={open}
          onClick={()=>toggle(folder.id)}>
          <Chevron size={14} aria-hidden="true"/><Icon size={16} aria-hidden="true"/>
          <span>{folder.name}</span><small aria-label={`${folder.count} metrics`}>{folder.count}</small>
        </button>
        {open && <MetricBranches node={folder} selected={selected} expanded={expanded} toggle={toggle} choose={choose}/>}
      </li>;
    })}
    {[...node.metrics].sort((a,b)=>compare(a.name,b.name) || a.key.localeCompare(b.key)).map(metric=>
      <li key={metric.key}><button type="button" data-metric className="review-metric-leaf"
        aria-current={metric.key===selected ? "true" : undefined} title={metric.key} onClick={()=>choose(metric.key)}>
        <ChartNoAxesCombined size={15} aria-hidden="true"/><span>{metric.name}</span>
        {metric.key===selected && <Check size={16} aria-hidden="true"/>}
      </button></li>)}
  </ul>;
}

export function MetricPicker({ keys, selected, onSelect, emptyLabel }: {
  keys: string[]; selected: string; onSelect: (key: string) => void; emptyLabel: string;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const search = useRef<HTMLInputElement>(null);
  const title = useId();
  const [query,setQuery] = useState("");
  const [folds,setFolds] = useState(new Map<string,boolean>());
  const metrics = useMemo(()=>keys.map(key=>{
    const path=metricPath(key);
    return { key, name:path.at(-1)!, folders:path.slice(0,-1),
      search:`${key} ${path.join(" ")}`.toLowerCase() };
  }),[keys]);
  const current = metrics.find(metric=>metric.key===selected);
  const searching = query.trim().length>0;
  const matches = useMemo(()=>{
    const terms=query.toLowerCase().trim().split(/\s+/).filter(Boolean);
    return terms.length ? metrics.filter(metric=>terms.every(term=>metric.search.includes(term))) : metrics;
  },[metrics,query]);
  const tree = useMemo(()=>organize(matches),[matches]);
  const active = current ? "/"+current.folders.join("/") : "";
  const expanded = (id: string)=>folds.get(id) ?? (searching || active===id || active.startsWith(id+"/"));
  const reset = (text: string)=>{setQuery(text);setFolds(new Map());};
  const choose = (key: string)=>{dialog.current?.close();onSelect(key);};
  return <>
    <button type="button" className="review-run-picker review-metric-trigger" aria-haspopup="dialog"
      aria-label="Choose metric" disabled={!keys.length} title={selected}
      onClick={()=>{reset("");dialog.current?.showModal();search.current?.focus();}}>
      <ChartNoAxesCombined size={17} aria-hidden="true"/>
      <span><small>{current?.folders.join(" / ") ?? "Metric"}</small>
        <strong>{current?.name ?? emptyLabel}</strong></span>
      <ChevronDown size={16} aria-hidden="true"/>
    </button>
    <dialog ref={dialog} className="review-dialog review-metric-dialog" aria-labelledby={title}
      onClick={event=>{if(event.target===event.currentTarget) dialog.current?.close();}}
      onKeyDown={event=>{if(event.key==="Escape"){event.preventDefault();dialog.current?.close();}}}>
      <div className="review-dialog-content">
        <header><h2 id={title}>Choose a metric</h2>
          <button type="button" className="review-icon-button" aria-label="Close metric picker"
            onClick={()=>dialog.current?.close()}><X size={17}/></button>
        </header>
        <div className="review-picker-filters"><label className="review-picker-search"><Search size={17} aria-hidden="true"/>
          <input ref={search} aria-label="Search metrics" placeholder="Search by metric, timeframe, or split"
            value={query} onChange={event=>reset(event.target.value)}
            onKeyDown={event=>{
              if (event.key==="Enter" && matches.length===1) {event.preventDefault();choose(matches[0].key);}
              if (event.key==="ArrowDown") {
                event.preventDefault();
                dialog.current?.querySelector<HTMLElement>("button[data-metric]")?.focus();
              }
            }}/>
        </label></div>
        <div className="review-picker-results review-metric-results">
          {matches.length ? <MetricBranches node={tree} selected={selected} expanded={expanded}
            toggle={id=>setFolds(previous=>new Map(previous).set(id,!expanded(id)))} choose={choose}/>
            : <p className="review-empty">No metrics match this search.</p>}
        </div>
        <footer><span role="status">{matches.length.toLocaleString()} {matches.length===1?"metric":"metrics"}{searching && " found"}</span>
          {searching && <button type="button" className="review-control" onClick={()=>{reset("");search.current?.focus();}}>Clear search</button>}
        </footer>
      </div>
    </dialog>
  </>;
}
