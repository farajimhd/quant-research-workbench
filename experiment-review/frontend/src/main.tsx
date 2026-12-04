import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { Activity, BarChart3, ChartNoAxesCombined, FlaskConical, FolderOpen, Layers3, List, Maximize2, Minimize2, RotateCcw, Search } from "lucide-react";
import { WorkspaceWindow, type WorkspaceWindowLayout } from "../shared/components/WorkspaceCanvas";
import { APP_THEMES, applyThemeDefinition, type AppThemeId } from "../shared/theme";
import { Breakdown, Comparison, Curves, Evidence, RunLogs, TargetDistribution, type Bucket } from "./Panels";
import { PanelPicker, RunPicker, RunProgress } from "./RunControls";
import { OriginChart, TickerExplorer, type TickerSelection } from "./TickerExplorer";
import { integer, number, useLocal, useRead, type Evaluation, type Report, type Run } from "./data";
import "@fontsource-variable/inter/wght.css";
import "@fontsource-variable/public-sans/wght.css";
import "../shared/styles.css";
import "./review.css";

const CATALOG = {
  runs: { title: "Runs", icon: FolderOpen, group: "Monitor", hint: "Open a recent experiment from the canvas." },
  curves: { title: "Learning curves", icon: ChartNoAxesCombined, group: "Monitor", hint: "Plot loss, learning rate, and other metrics over optimizer steps." },
  breakdown: { title: "Evaluation breakdown", icon: Layers3, group: "Analyze forecasts", hint: "Inspect MAE, direction, and baseline skill by price and signed move." },
  distribution: { title: "Target distribution", icon: BarChart3, group: "Analyze forecasts", hint: "Compare the full training census, training sample, and held-out moves by price and horizon." },
  tickers: { title: "Ticker explorer", icon: Search, group: "Analyze forecasts", hint: "Rank symbols by forecast error using saved ticker metrics." },
  forecasts: { title: "Forecast inspector", icon: BarChart3, group: "Analyze forecasts", hint: "Inspect saved predictions, actual closes, and elapsed time." },
  "origin-chart": { title: "Forecast chart", icon: ChartNoAxesCombined, group: "Analyze forecasts", hint: "Open historical candles and forecast paths for a sampled origin." },
  comparison: { title: "Run comparison", icon: Activity, group: "Compare and audit", hint: "Overlay a shared metric from two experiments." },
  logs: { title: "Logs and provenance", icon: List, group: "Compare and audit", hint: "Inspect indexed journal entries, checkpoints, and dataset identity." },
};
type Id = keyof typeof CATALOG;
const defaults: Id[] = ["runs", "curves", "breakdown"];

function App() {
  const [theme, setTheme] = useLocal<AppThemeId>("experiment-review:theme","light");
  const [scale, setScale] = useLocal("experiment-review:scale",1);
  const [opened, setOpened] = useLocal<Id[]>("experiment-review:open",defaults);
  const [progressOpen, setProgressOpen] = useLocal("experiment-review:progress-open",true);
  const [layouts, setLayouts] = useLocal<Partial<Record<Id, WorkspaceWindowLayout>>>("experiment-review:layout",{});
  const [runId, setRun] = useLocal<string>("experiment-review:selected-run","");
  const [reportId, setReport] = useState("");
  const [horizon, setHorizon] = useLocal("experiment-review:horizon","1s/h01");
  const [bucket, setBucket] = useState<Bucket|null>(null);
  const [tickerSelection, setTickerSelection] = useState<{runId: string; value: TickerSelection}>();
  const [focus, setFocus] = useState<Id | "progress">();
  const [width, setWidth] = useState(0);
  const canvas = useRef<HTMLDivElement>(null);
  const runQuery = useRead<Run[]>("/api/runs",4000);
  const runs = runQuery.data ?? [];
  const pinnedRun = runs.find(r=>r.id===runId);
  const run = pinnedRun ?? [...runs].sort((a,b)=>Number(b.state==="running")-Number(a.state==="running") ||
    (b.updated ?? 0)-(a.updated ?? 0))[0];
  const chartSelection = tickerSelection?.runId===run?.id ? tickerSelection?.value : undefined;
  const base = run ? "/api/runs/"+run.id : "";
  const reports = useRead<Evaluation[]>(base ? base+"/reports" : null,6000).data ?? [];
  const selected = reports.find(r=>r.id===reportId) ?? reports[0];
  const evalResponse = useRead<Report>(selected ? base+"/report?name="+encodeURIComponent(selected.id) : null,
    selected?.id.endsWith("-latest.json") || selected?.id==="validation-final.json" ? 6000 : 0);
  const selectedReport = evalResponse.data;
  const selectReport = (id: string) => { setReport(id); setBucket(null); };
  const selectRun = (id: string) => { setRun(id); selectReport(""); setTickerSelection(undefined); };
  const selectStep = (step: number) => {
    const candidate = reports.filter(r=>typeof r.step==="number").reduce<Evaluation|undefined>((best,r) =>
      !best || Math.abs(r.step!-step)<Math.abs(best.step!-step) ? r : best,undefined);
    if (candidate) selectReport(candidate.id);
  };

  useLayoutEffect(() => { applyThemeDefinition(document.documentElement,theme); },[theme]);
  useEffect(() => {
    const root=document.documentElement;
    root.style.setProperty("--app-zoom",String(scale));
    root.style.setProperty("--app-zoom-inverse",String(1/scale));
    root.style.setProperty("--app-zoomed-viewport-width",`calc(100vw / ${scale})`);
    root.style.setProperty("--app-zoomed-viewport-height",`calc(100vh / ${scale})`);
  },[scale]);
  useEffect(() => {
    if (!canvas.current) return;
    const observer = new ResizeObserver(entries=>setWidth(Math.floor(entries[0].contentRect.width)));
    observer.observe(canvas.current);
    return () => observer.disconnect();
  },[]);
  useEffect(() => {
    if (focus) {
      document.getElementById("review-panel-"+focus)?.scrollIntoView({ block:"nearest" });
      setFocus(undefined);
    }
  }, [focus]);

  const compact = width < 850;
  const side = Math.max(295,Math.floor(width*.27));
  const layout = (id: Id): WorkspaceWindowLayout => {
    const old = layouts[id];
    if (old) return { ...old,w:Math.min(old.w,width),x:Math.min(old.x,Math.max(0,width-Math.min(old.w,width))) };
    const base = { x:side+12, y:0, w:Math.max(320,width-side-12), h:355, z:1, fullscreen:false,minimized:false };
    if (id==="runs") return { ...base,x:0,w:side,h:375 };
    if (id==="breakdown") return { ...base,y:367,h:620 };
    if (id==="curves") return base;
    const preceding = opened.filter(k=>!defaults.includes(k)).slice(0,opened.filter(k=>!defaults.includes(k)).indexOf(id));
    return { ...base,x:0,y:1000+preceding.reduce((height,k)=>height+(k==="origin-chart" ? 735 : k==="tickers" ? 535 : 445),0),
      w:id==="origin-chart" || id==="tickers" || id==="distribution" ? width : Math.min(width,1000),
      h:id==="origin-chart" ? 720 : id==="tickers" ? 520 : 430 };
  };
  const update=(id: Id,patch: Partial<WorkspaceWindowLayout>)=>setLayouts(v=>({...v,[id]:{ ...(v[id] ?? layout(id)),...patch }}));
  const raise=(id: Id)=>setLayouts(current=>{
    const active = current[id] ?? layout(id);
    const otherTop = Math.max(0,...opened.filter(key=>key!==id).map(key=>current[key]?.z ?? 1));
    return active.z>otherTop ? current : {...current,[id]:{...active,z:otherTop+1}};
  });
  const catalog = [{id:"progress" as const, title:"Run progress", icon:Activity, group:"Monitor",
                    hint:"See pass progress, throughput, GPU use, and ETAs.", open:progressOpen},
    ...(Object.keys(CATALOG) as Id[]).map(id=>({id,...CATALOG[id],open:opened.includes(id)}))];
  const openPanel = (id: Id | "progress") => {
    if(id==="progress")setProgressOpen(true);
    else {
      setOpened(v=>v.includes(id)?v:[...v,id]);
      setLayouts(current=>Object.fromEntries(Object.entries(current).map(([key,value])=>[
        key,{...value,fullscreen:key===id && value.fullscreen,minimized:key===id ? false : value.minimized},
      ])));
    }
    setFocus(id);
  };
  const renderPanel = (id: Id) => {
    if (id==="runs") return <div className="review-run-list">
      {runs.slice(0,12).map(r => <button key={r.id} type="button" className={r.id===run?.id ? "selected" : ""} aria-pressed={r.id===run?.id} onClick={()=>selectRun(r.id)}>
        <b>{r.name}</b><span><i className={`review-dot ${r.state}`} />{r.state} · step {integer(r.step)}</span>
      </button>)}
      {runs.length>12 && <p className="review-muted">Browse experiments to search all {integer(runs.length)} runs.</p>}
      {!runs.length && <p className="review-empty">{runQuery.error ?? "Looking for experiment artifacts in the configured local folders."}</p>}
    </div>;
    if (!run) return <p className="review-empty">Select an indexed run.</p>;
    if (id==="curves") return <Curves key={run.id} base={base} theme={theme} select={selectStep} />;
    if (id==="distribution") return <TargetDistribution key={run.id} base={base} reports={reports} />;
    if (id==="breakdown") return <>
      {evalResponse.error && <p role="status" className="review-muted">{evalResponse.error}</p>}
      <Breakdown report={selectedReport} selected={selected} reports={reports} reportId={selected?.id ?? ""}
        unit={run.progress_unit}
        onSelect={selectReport} bucket={bucket} setBucket={setBucket} horizon={horizon}
        setHorizon={h=>{setHorizon(h);setBucket(null);}} />
    </>;
    if (id==="tickers") return <TickerExplorer key={run.id} base={base} reports={reports} selected={selected} horizon={horizon} bucket={bucket}
      open={selection=>{setTickerSelection({runId:run.id,value:selection});openPanel("origin-chart");}} />;
    if (id==="origin-chart") return <OriginChart key={run.id+JSON.stringify(chartSelection)}
      base={base} selection={chartSelection} reports={reports} horizon={horizon} theme={theme} />;
    if (id==="forecasts") return <Evidence base={base} kind={id} report={selected} horizon={horizon} bucket={bucket} />;
    if (id==="comparison") return <Comparison run={run} runs={runs} theme={theme} />;
    return <RunLogs run={run} />;
  };

  const extent = Math.max(450,...opened.map(id=>{const l=layout(id);return l.y+(l.minimized ? 28:l.h)+8;}));
  const fullscreen = opened.find(id=>layouts[id]?.fullscreen);
  useEffect(()=>{
    if (!fullscreen) return;
    const close = (event: KeyboardEvent) => {
      if (event.key==="Escape" && !event.defaultPrevented) {
        setLayouts(current=>({...current,[fullscreen]:{...current[fullscreen]!,fullscreen:false}}));
      }
    };
    window.addEventListener("keydown",close);
    return ()=>window.removeEventListener("keydown",close);
  },[fullscreen,setLayouts]);
  return <main className="experiment-shell">
    <header className="review-top">
      <div className="review-brand"><FlaskConical size={19}/><div><span>Research</span><h1>Experiment Review</h1></div></div>
      <div className="review-settings">
        <label>Theme <select aria-label="Theme" value={theme} onChange={e=>setTheme(e.target.value as AppThemeId)}>
          {APP_THEMES.map(t=><option value={t.themeId} key={t.themeId}>{t.themeId}</option>)}
        </select></label>
        <label>Scale <select aria-label="Scale" value={scale} onChange={e=>setScale(Number(e.target.value))}>
          {[.8,.9,1,1.1,1.25].map(n=><option key={n} value={n}>{n*100}%</option>)}
        </select></label>
      </div>
    </header>
    <section className="review-toolbar" aria-label="Workspace controls">
      <RunPicker runs={runs} current={run} follow={!pinnedRun} onSelect={selectRun}/>
      <div className="review-toolbar-actions">
      <PanelPicker panels={catalog} onSelect={openPanel}/>
      <button className="button secondary compact review-reset" onClick={()=>{setOpened(defaults);setProgressOpen(true);setLayouts({});}}>
        <RotateCcw size={14}/> Reset layout</button>
      </div>
    </section>
    {runQuery.error && <p role="status" className="review-error">Backend unavailable. Showing the last loaded results.</p>}
    {run && run.indexed < run.journal_bytes - 1000000 && <p className="review-muted" role="status">
      Indexing chart history · {number(100*run.indexed/run.journal_bytes,1)}% read. Saved evaluations are available now.
    </p>}
    {progressOpen && <RunProgress run={run} onClose={()=>setProgressOpen(false)}/>}
    <div className={`review-canvas ${compact?"review-compact":""}`} ref={canvas} data-maximized={Boolean(fullscreen)}
      style={compact ? undefined : { minHeight: extent }}>
      {opened.map(id=>{
        const { title,icon:Icon }=CATALOG[id];
        const maximized=fullscreen===id;
        if(compact && id!=="origin-chart") return <section className="review-stack" data-maximized={maximized} id={"review-panel-"+id} key={id}><header><Icon size={15}/>{title}
          <div className="review-stack-actions">
            <button className="toolbar-button compact" aria-label={`${maximized?"Exit fullscreen":"Fullscreen"} ${title}`}
              onClick={()=>update(id,{fullscreen:!maximized,minimized:false})}>{maximized?<Minimize2 size={13}/>:<Maximize2 size={13}/>}</button>
            <button className="toolbar-button compact" aria-label={`Close ${title}`} onClick={()=>setOpened(v=>v.filter(k=>k!==id))}>×</button>
          </div>
        </header><div className="review-panel-body">{renderPanel(id)}</div></section>;
        return <div key={id} className="review-window-frame" data-maximized={maximized}
          onPointerDownCapture={()=>raise(id)} onFocusCapture={()=>raise(id)}>
          <WorkspaceWindow id={id} title={title} compact stacked={compact} icon={<Icon size={15}/>}
            layout={compact ? {...layout(id),minimized:false} : layout(id)}
            canvasTargets={[]} canPopOut={false} meta={{status:runQuery.error?"stale":run?"ready":"idle",sourceLabel:"Local artifacts"}}
            onFocus={()=>raise(id)}
            onLayoutChange={(_,patch)=>update(id,patch)} onClose={()=>setOpened(v=>v.filter(k=>k!==id))}
            onMoveToCanvas={()=>{}} onPopOut={()=>{}}><div className="review-panel-body" id={"review-panel-"+id}>{renderPanel(id)}</div></WorkspaceWindow>
        </div>;
      })}
      {!opened.length && <p className="review-empty">Choose Add panel to reopen a container.</p>}
    </div>
  </main>;
}
createRoot(document.getElementById("root")!).render(<App/>);
