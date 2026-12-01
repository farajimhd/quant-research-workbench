import { Fragment, useMemo, useRef, useState } from "react";
import { Activity, ChevronDown, FolderSearch, Plus, Search, X, type LucideIcon } from "lucide-react";
import { integer, number, useRead, type Run } from "./data";

const PAGE_SIZE = 12;

export function RunPicker({ runs, current, follow, onSelect }: {
  runs: Run[]; current?: Run; follow: boolean; onSelect: (id: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const searchInput = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState("");
  const [family, setFamily] = useState("");
  const [state, setState] = useState("");
  const [page, setPage] = useState(0);
  const families = useMemo(() => [...new Set(runs.map(run => run.family))].sort(), [runs]);
  const states = useMemo(() => [...new Set(runs.map(run => run.state))].sort(), [runs]);
  const matches = useMemo(() => {
    const words = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
    return runs.filter(run => (!family || run.family===family) && (!state || run.state===state) &&
      words.every(word => [run.name, run.family, run.revision, run.state].join(" ").toLowerCase().includes(word)))
      .sort((a,b)=>Number(b.state==="running")-Number(a.state==="running") ||
        (b.updated ?? 0)-(a.updated ?? 0) || a.name.localeCompare(b.name));
  }, [runs,query,family,state]);
  const currentPage=Math.min(page,Math.max(0,Math.ceil(matches.length/PAGE_SIZE)-1));
  const offset=currentPage*PAGE_SIZE;
  return <>
    <button type="button" className="review-run-picker" aria-haspopup="dialog" aria-label="Browse experiments"
      disabled={!runs.length} onClick={()=>{dialog.current?.showModal();searchInput.current?.focus();}}>
      <FolderSearch size={17}/><span><small>{follow ? "Following active run" : "Selected experiment"}</small>
        <strong>{current?.name ?? "Waiting for local runs"}</strong></span>
      <ChevronDown size={16}/>
    </button>
    <dialog ref={dialog} className="review-dialog" aria-labelledby="review-picker-title"
      onClick={event=>{if(event.target===event.currentTarget) dialog.current?.close();}}>
      <div className="review-dialog-content">
        <header><h2 id="review-picker-title">Browse experiments</h2>
          <button type="button" className="review-icon-button" aria-label="Close experiment browser" onClick={()=>dialog.current?.close()}><X size={17}/></button></header>
        <div className="review-picker-filters">
          <label className="review-picker-search"><Search size={15}/><input ref={searchInput} aria-label="Search experiments"
            value={query} onChange={e=>{setQuery(e.target.value);setPage(0);}} placeholder="Search by name, family, or revision"/></label>
          <select aria-label="Experiment family" value={family} onChange={e=>{setFamily(e.target.value);setPage(0);}}>
            <option value="">All families</option>{families.map(v=><option key={v}>{v}</option>)}</select>
          <select aria-label="Experiment status" value={state} onChange={e=>{setState(e.target.value);setPage(0);}}>
            <option value="">All statuses</option>{states.map(v=><option key={v}>{v}</option>)}</select>
        </div>
        <div className="review-picker-results">
          <button type="button" className={follow ? "selected" : ""} aria-pressed={follow}
            onClick={()=>{onSelect("");dialog.current?.close();}}>
            <span><strong>Follow active run</strong><small>Open the latest running experiment automatically</small></span>
          </button>
          {matches.slice(offset,offset+PAGE_SIZE).map((run,index)=><Fragment key={run.id}>
            {(index===0 || (run.state==="running") !== (matches[offset+index-1].state==="running")) &&
              <h3 className="review-picker-group">{run.state==="running"?"Running":"Other experiments"}</h3>}
            <button type="button"
            className={run.id===current?.id?"selected":""} aria-pressed={run.id===current?.id}
            onClick={()=>{onSelect(run.id);dialog.current?.close();}}>
            <span><strong>{run.name}</strong><small>{run.family} · Step {integer(run.step)}</small></span>
            <span className="review-picker-state"><i className={`review-dot ${run.state}`}/>{run.state}</span>
          </button></Fragment>)}
          {!matches.length && <p className="review-empty">No experiments match these filters.</p>}
        </div>
        <footer><span role="status">{matches.length ? `${offset+1}–${Math.min(offset+PAGE_SIZE,matches.length)} of ${integer(matches.length)}` : "0 matches"}</span>
          <div><button type="button" className="review-control" disabled={!offset} onClick={()=>setPage(currentPage-1)}>Previous</button>
            <button type="button" className="review-control" disabled={offset+PAGE_SIZE>=matches.length} onClick={()=>setPage(currentPage+1)}>Next</button></div>
        </footer>
      </div>
    </dialog>
  </>;
}

type PanelOption<T extends string> = {
  id: T; title: string; group: string; hint: string; icon: LucideIcon; open: boolean;
};

export function PanelPicker<T extends string>({ panels, onSelect }:
  { panels: PanelOption<T>[]; onSelect: (id: T) => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const searchInput = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState("");
  const words = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
  const matches = panels.filter(panel => words.every(word =>
    `${panel.title} ${panel.group} ${panel.hint}`.toLowerCase().includes(word)));
  const groups = [...new Set(matches.map(panel => panel.group))];
  const choose = (id: T) => { dialog.current?.close(); onSelect(id); };
  return <>
    <button type="button" className="review-panel-picker" aria-haspopup="dialog"
      onClick={()=>{setQuery("");dialog.current?.showModal();searchInput.current?.focus();}}>
      <Plus size={17}/><span>Find a panel</span><Search size={14}/>
    </button>
    <dialog ref={dialog} className="review-dialog review-panel-dialog" aria-labelledby="review-panel-picker-title"
      onClick={event=>{if(event.target===event.currentTarget)dialog.current?.close();}}>
      <div className="review-dialog-content">
        <header><h2 id="review-panel-picker-title">Find a panel</h2>
          <button type="button" className="review-icon-button" aria-label="Close panel search" onClick={()=>dialog.current?.close()}><X size={17}/></button></header>
        <div className="review-picker-filters"><label className="review-picker-search"><Search size={17}/>
          <input ref={searchInput} aria-label="Search panels" value={query} placeholder="Try GPU, MAE, or checkpoints"
            onChange={event=>setQuery(event.target.value)}
            onKeyDown={event=>{
              if(event.key==="Enter" && matches.length===1){
                event.preventDefault();
                choose(matches[0].id);
              }
            }} />
        </label></div>
        <div className="review-picker-results review-panel-options">
          {groups.map(group=><section key={group}>
            <h3 className="review-picker-group">{group}</h3>
            {matches.filter(panel=>panel.group===group).map(({id,title,icon:Icon,hint,open})=>
              <button type="button" key={id} onClick={()=>choose(id)}>
                <Icon className="review-panel-option-icon" size={18}/>
                <span className="review-panel-option-copy"><strong>{title}</strong><small>{hint}</small></span>
                <span className="review-picker-state">{open?"Go to":"Add"}</span>
              </button>)}
          </section>)}
          {!matches.length && <p className="review-empty">No panels match this search.</p>}
        </div>
        <footer><span role="status">{matches.length} {matches.length===1?"panel":"panels"}</span>
          {words.length>0 && <button type="button" className="review-control" onClick={()=>{setQuery("");searchInput.current?.focus();}}>Clear search</button>}
        </footer>
      </div>
    </dialog>
  </>;
}

type Status = {
  completed_epochs?: number; pass_index?: number; epochs?: number;
  overall?: number; pass_fraction?: number; pass_total?: number; pass_done?: number; origins_left?: number;
  train_live?: number; train_median?: number; loss?: number; lr?: number; gpu?: number; gpu_mib?: number; power?: number;
  saved?: number; updated?: number; pass_eta?: number; live_eta?: number; run_eta?: number;
  next_step?: number; next_eta?: number; eval_eta?: number; eval_scope?: string;
  evaluation?: { step?: number; origins?: number; loss?: number; origins_per_second?: number; seconds?: number };
  validation_state?: string; validation_sessions?: number; validation_done?: number;
  validation_total?: number; progress_unit?: "bars" | "origins";
  preparation?: { done?: number; total?: number; rate?: number } | null;
  target_policy?: { version: string; price: string; activity: string; shape: string } | null;
  lr_schedule?: { start: number; end: number } | null;
};

const duration = (seconds?: number | null) => {
  if (seconds == null) return "—";
  if (seconds < 60) return Math.round(seconds)+"s";
  if (seconds < 3600) return Math.floor(seconds/60)+"m";
  return Math.floor(seconds/3600)+"h "+Math.floor(seconds/60)%60+"m";
};

function ProgressRow({ label, value: v, detail }: { label: string; value?: number | null; detail: string }) {
  const ratio=v==null ? undefined : Math.max(0,Math.min(v,1));
  return <div className="review-progress-row">
    <label><b>{label}</b><span>{ratio==null?"—":number(100*ratio,1)+"%"}</span>
      <progress aria-label={label} value={ratio} max={1}/></label>
    <small>{detail}</small>
  </div>;
}

function Metrics({ title, items }: { title: string; items: [string, string][] }) {
  return <section className="review-metric-group"><h3>{title}</h3><dl>{items.map(([label,value])=>
    <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl></section>;
}

export function RunProgress({ run, onClose }: { run?: Run; onClose: () => void }) {
  const source=useRead<Status>(run ? `/api/runs/${run.id}/status` : null,2000);
  const s=source.data;
  const pass=s?.pass_index ?? run?.pass_index;
  const epochs=s?.epochs ?? run?.passes;
  const unit=s?.progress_unit ?? run?.progress_unit ?? "origins";
  const rate=(n?: number|null)=>n==null?"—":integer(Math.round(n))+` ${unit}/s`;
  const validationUnit=unit==="bars"?"bars":"sessions";
  const validationTotal=s?.validation_total ?? s?.validation_sessions;
  const prep=s?.preparation;
  const evaluation=s?.evaluation;
  const state=s?.validation_state;
  const valPercentage=state==="complete"?1:state==="pending"?0:
    s?.validation_done!=null && validationTotal ? s.validation_done/validationTotal : undefined;
  const valLabel=state==="complete"?`Complete · pass ${integer(pass)}`:state==="running"?
    (s?.validation_done==null?"Waiting for first count":`${integer(s.validation_done)} / ${integer(validationTotal)} ${validationUnit}`):
    (validationTotal==null?"Waiting for coverage":`Pending · ${integer(validationTotal)} ${validationUnit}`);
  const age=s?.updated==null?undefined:Math.max(0,Date.now()/1000-s.updated);
  return <section className="review-progress" id="review-panel-progress" aria-labelledby="review-progress-title">
    <header className="review-progress-header">
      <h2 id="review-progress-title"><Activity size={17}/> Run progress</h2>
      {run && <span className="review-progress-state"><i className={`review-dot ${run.state}`}/><b>{run.state}</b>
        <span>{run.stage && run.stage!==run.state ? ` · ${run.stage}`:""}
          {age!=null ? ` · ${duration(age)} old`:""}</span></span>}
      <button type="button" className="review-icon-button" onClick={onClose} aria-label="Close Run progress"><X size={17}/></button>
    </header>
    {source.error && <p className="review-muted" role="status">Unable to refresh live progress. Showing last available values.</p>}
    {!run ? <p className="review-empty">Select an experiment to see its progress.</p> :
      <div className="review-progress-body">
        <section className="review-progress-primary">
          {prep && <ProgressRow label="Preparing bar pools"
            value={prep.total && prep.done!=null?prep.done/prep.total:undefined}
            detail={`${integer(prep.done)} / ${integer(prep.total)} sessions${prep.rate==null?"":` · ${number(prep.rate,1)} sessions/s`}`}/>}
          <ProgressRow label="Overall training" value={s?.overall}
            detail={s?.completed_epochs!=null && epochs!=null
              ? `${integer(s.completed_epochs)} of ${integer(epochs)} epochs completed` : "Waiting for epoch count"}/>
          <ProgressRow label="Current pass" value={s?.pass_fraction ?? run.fraction}
            detail={s?.pass_total!=null?`${integer(s.pass_done)} / ${integer(s.pass_total)} ${unit} · pass ${integer(pass)} of ${integer(epochs)}`:
              `Pass ${integer(pass)} of ${integer(epochs)}`}/>
          <ProgressRow label="Full validation" value={valPercentage} detail={valLabel}/>
        </section>
        <div className="review-progress-readouts">
          <Metrics title="Training" items={[
            ["Train live",rate(s?.train_live ?? run.rate)],["Train median",rate(s?.train_median)],
            ["Train loss",number(s?.loss,4)],["Learning rate",s?.lr==null?"—":s.lr.toExponential(3)],
            ["Optimizer step",integer(run.step)],["Saved step",integer(s?.saved ?? run.saved)],
            ["GPU / memory",s?.gpu==null?"—":`${number(s.gpu,0)}% · ${number(s.gpu_mib==null?null:s.gpu_mib/1024,1)} GiB`],
            ["GPU power",s?.power==null?"—":`${number(s.power,0)} W`],
            [unit==="bars"?"Trained bars":"Trained origins",integer(run.origins)],
            [unit==="bars"?"Pass bars left":"Pass origins left",integer(s?.origins_left)],
          ]}/>
          <Metrics title="Evaluation & estimates" items={[
            ["Latest evaluation",s?.eval_scope ? `${s.eval_scope} · step ${integer(evaluation?.step)}`:"—"],
            ["Evaluation speed",rate(evaluation?.origins_per_second)],
            ["Evaluation loss",number(evaluation?.loss,4)],
            ["Evaluation duration",duration(evaluation?.seconds)],
            ["Current pass ETA",duration(s?.pass_eta ?? run.pass_eta)],
            ["Pass ETA at live rate",duration(s?.live_eta)],["All passes ETA",duration(s?.run_eta)],
            ["Next development",s?.next_step==null?"—":`${duration(s.next_eta)} · step ${integer(s.next_step)}`],
            ["Full evaluation estimate",duration(s?.eval_eta)],
            ["Pass size",integer(s?.pass_total)],
          ]}/>
        </div>
      </div>}
    <footer>
      {s?.target_policy?.version==="last-completed-by-timeframe-v1" && <div>
        <strong>Forecast targets</strong> · Raw price ratio · Activity coordinate ratio · Last completed candle in each timeframe
        {s.lr_schedule && ` · LR ${s.lr_schedule.start.toExponential()} → ${s.lr_schedule.end.toExponential()} once per pass`}
      </div>}
      Training ETAs use recent throughput and exclude evaluation and downtime.
    </footer>
  </section>;
}
