import { useEffect, useRef } from "react";
import { ColorType, createChart, LineSeries, type IChartApi, type ISeriesApi, type Time, type UTCTimestamp } from "lightweight-charts";
import { integer, type Points } from "./data";

type Curve = { label: string; points: Points; color: string };

export function CurveChart({ curves, theme, select }: { curves: Curve[]; theme: string; select?: (step: number) => void }) {
  const box = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const lines = useRef(new Map<string, ISeriesApi<"Line">>());
  const signature = useRef("");
  const choose = useRef(select);
  choose.current = select;
  useEffect(() => {
    if (!box.current) return;
    const tokens = getComputedStyle(document.documentElement);
    const token = (name: string) => tokens.getPropertyValue(name).trim();
    const chart = createChart(box.current, {
      autoSize: true,
      layout: { background: { type: ColorType.Solid, color: token("--chart-background") },
        textColor: token("--chart-text"), attributionLogo: false },
      grid: { vertLines: { color: token("--chart-grid") }, horzLines: { color: token("--chart-grid") } },
      timeScale: { tickMarkFormatter: (step: Time) => Intl.NumberFormat(undefined, { notation: "compact" }).format(Number(step)) },
      localization: { timeFormatter: (step: Time) => typeof step === "number" ? integer(step) : String(step) },
    });
    chartRef.current = chart;
    chart.subscribeClick(event => { if (typeof event.time === "number") choose.current?.(event.time); });
    return () => { lines.current.clear(); signature.current=""; chartRef.current=null; chart.remove(); };
  }, [theme]);
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const active = curves.filter(curve => curve.points.length);
    for (const [label,line] of lines.current) {
      if (!active.some(curve => curve.label===label)) { chart.removeSeries(line); lines.current.delete(label); }
    }
    const tokens=getComputedStyle(document.documentElement);
    for (const curve of active) {
      let line=lines.current.get(curve.label);
      if (!line) {
        line=chart.addSeries(LineSeries,{color:tokens.getPropertyValue(curve.color).trim(),lineWidth:2,
          lastValueVisible:false,priceLineVisible:false,title:curve.label,pointMarkersVisible:curve.points.length<35});
        lines.current.set(curve.label,line);
      }
      line.setData(curve.points.map(([step,value])=>({time:step as UTCTimestamp,value})));
    }
    const key=active.map(c=>c.label).join("|");
    if (signature.current !== key) { signature.current=key; chart.timeScale().fitContent(); }
  }, [curves,theme]);
  return <>
    {!curves.some(c => c.points.length) && <p className="review-empty">Waiting for metric points from the local journal.</p>}
    <div className="review-chart" aria-label="Metrics by optimizer step" ref={box} />
  </>;
}
