import { useEffect, useRef } from "react";
import { ColorType, createChart, LineSeries, type IChartApi, type ISeriesApi, type PriceFormatCustom, type Time, type UTCTimestamp } from "lightweight-charts";
import { integer, type Points } from "./data";

type Curve = { label: string; points: Points; color: string };

function valueScale(curves: Curve[]) {
  let low = Infinity, high = -Infinity;
  for (const curve of curves) {
    for (const [,value] of curve.points) {
      low = Math.min(low,value);
      high = Math.max(high,value);
    }
  }
  if (!curves.length) low = high = 0;
  const magnitude = Math.max(Math.abs(low),Math.abs(high));
  // Moving small series into visible numerical units also keeps the chart
  // library's tick-generation tolerance from swallowing their variation.
  const unit = magnitude > 0 && magnitude < .01 ? 10**Math.max(-308,Math.floor(Math.log10(magnitude))) : 1;
  const span = (high/unit) - (low/unit);
  const minimumStep = span > 0 ? span/100 : (magnitude/unit || 1)/1000;
  const minMove = 10**Math.max(-14,Math.min(-2,Math.floor(Math.log10(minimumStep))));
  const digits = Math.max(4,Math.min(15,Math.ceil(Math.log10((magnitude/unit || 1)/minMove))+1));
  const common = { maximumSignificantDigits:digits };
  const decimal = new Intl.NumberFormat(undefined,common);
  const scientific = new Intl.NumberFormat(undefined,{...common,notation:"scientific"});
  const format: PriceFormatCustom = { type:"custom", minMove, formatter: coordinate=>{
    const value = coordinate*unit;
    return (value !== 0 && (Math.abs(value)<.01 || Math.abs(value)>=1e9) ? scientific : decimal).format(value);
  }};
  return { unit, format, signature:`${unit}/${minMove}/${digits}` };
}

export function CurveChart({ curves, theme, select }: { curves: Curve[]; theme: string; select?: (step: number) => void }) {
  const box = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const lines = useRef(new Map<string, ISeriesApi<"Line">>());
  const signature = useRef("");
  const previousScale = useRef<{ unit: number; signature: string } | null>(null);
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
    return () => { lines.current.clear(); signature.current=""; previousScale.current=null; chartRef.current=null; chart.remove(); };
  }, [theme]);
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const active = curves.filter(curve => curve.points.length);
    const scale = valueScale(active);
    if (previousScale.current?.unit !== scale.unit) chart.priceScale("right").applyOptions({ autoScale:true });
    for (const [label,line] of lines.current) {
      if (!active.some(curve => curve.label===label)) { chart.removeSeries(line); lines.current.delete(label); }
    }
    const tokens=getComputedStyle(document.documentElement);
    for (const curve of active) {
      let line=lines.current.get(curve.label);
      if (!line) {
        line=chart.addSeries(LineSeries,{color:tokens.getPropertyValue(curve.color).trim(),lineWidth:2,
          priceFormat:scale.format,
          lastValueVisible:false,priceLineVisible:false,title:curve.label,pointMarkersVisible:curve.points.length<35});
        lines.current.set(curve.label,line);
      } else if (previousScale.current?.signature !== scale.signature) {
        line.applyOptions({priceFormat:scale.format});
      }
      line.setData(curve.points.map(([step,value])=>({time:step as UTCTimestamp,value:value/scale.unit})));
    }
    previousScale.current=scale;
    const key=active.map(c=>c.label).join("|");
    if (signature.current !== key) { signature.current=key; chart.timeScale().fitContent(); }
  }, [curves,theme]);
  return <>
    {!curves.some(c => c.points.length) && <p className="review-empty">Waiting for metric points from the local journal.</p>}
    <div className="review-chart" aria-label="Metrics by optimizer step" ref={box} />
  </>;
}
