import { useMemo, type CSSProperties } from "react";
import { integer, movesV2, number, pricesV2, value, type Report } from "./data";

type Bucket = {price: number; move: number};
type Counts = [number, number, number];
const CLASSES = ["Down","Flat","Up"];
const CENTER = (movesV2.length-1)/2;
const actualClass = (move: number) => move<CENTER-1 ? 0 : move>CENTER+1 ? 2 : 1;
const names = movesV2.map((label,move) => move===CENTER-2 ? "−5 to <−1"
  : move===CENTER-1 ? "−1 to <0" : move===CENTER ? "Exactly 0"
  : move===CENTER+1 ? ">0 to +1" : move===CENTER+2 ? ">+1 to +5" : label);
const sum = (counts: number[]) => counts.reduce((total,count)=>total+count,0);
const ratio = (num: number, denom: number) => denom ? 100*num/denom : undefined;

export function DirectionBreakdown({report,horizon,bucket,setBucket}: {
  report?: Report; horizon: string; bucket: Bucket | null; setBucket: (bucket: Bucket | null)=>void;
}) {
  const bands = useMemo(()=>pricesV2.map((_,price)=>{
    const matrix: Counts[] = [[0,0,0],[0,0,0],[0,0,0]];
    const bins = names.map((_,move)=>{
      const prefix = `${horizon}/trade/fine_move_v2/${price}/${move}/`;
      const counts = [0,0,0] as Counts;
      for (const [i,label] of CLASSES.entries()) {
        counts[i] = value(report,prefix+`predicted_${label.toLowerCase()}_1bp_count`) ?? 0;
        matrix[actualClass(move)][i] += counts[i];
      }
      return counts;
    });
    return {matrix,bins};
  }),[report,horizon]);
  if (report?.direction_deadband_bps!==1) {
    return <p className="review-empty">This report predates the ±1 bp confusion counts. Choose a newer evaluation or use the exact-sign view.</p>;
  }
  const selected = bucket ? bands[bucket.price] : undefined;
  const chosen = selected && bucket ? selected.bins[bucket.move] : undefined;
  const cls = bucket ? actualClass(bucket.move) : 0;
  const negatives = selected?.matrix.filter((_,i)=>i!==cls);
  const fp = negatives?.reduce((n,row)=>n+row[cls],0) ?? 0;
  const tn = (negatives?.reduce((n,row)=>n+sum(row),0) ?? 0) - fp;
  return <>
    <div className="review-breakdown-key"><span><b>Down</b> &lt; −1 bp · <b>Flat</b> −1 through +1 bp · <b>Up</b> &gt; +1 bp</span>
      <span>Click a recall value to inspect the confusion counts.</span></div>
    <div className="review-direction-key">
      <span className="review-spectrum-legend review-direction-legend" aria-label="Score color scale from zero to one hundred percent">
        <b>Score</b><span>0%</span><i aria-hidden="true"/><span>100%</span>
      </span>
      <span>Red is lower, neutral is midrange, green is higher</span>
      <span>— unavailable</span>
    </div>
    {selected && chosen && bucket && <div className="review-direction-detail">
      <table className="review-table"><caption>{pricesV2[bucket.price]} · Confusion matrix across all actual moves</caption>
        <thead><tr><th scope="col">Actual ↓ / Predicted →</th>{CLASSES.map(c=><th key={c} scope="col">{c}</th>)}</tr></thead>
        <tbody>{selected.matrix.map((row,i)=><tr key={CLASSES[i]}><th scope="row">{CLASSES[i]}</th>
          {row.map((count,j)=><td key={j} className={count ? i===j ? "review-score-positive" : "review-score-negative" : undefined}>{integer(count)}</td>)}</tr>)}</tbody>
      </table>
      <table className="review-table"><caption>{names[bucket.move]} bps · {CLASSES[cls]} versus other directions</caption>
        <thead><tr><th scope="col">Actual ↓ / Predicted →</th><th scope="col">{CLASSES[cls]}</th><th scope="col">Other</th></tr></thead>
        <tbody><tr><th scope="row">Selected bin</th><td>{integer(chosen[cls])} TP</td><td>{integer(sum(chosen)-chosen[cls])} FN</td></tr>
          <tr><th scope="row">Other directions</th><td>{integer(fp)} FP</td><td>{integer(tn)} TN</td></tr></tbody>
      </table>
      <p className="review-muted">Predicted counts in selected bin · {chosen.map((count,i)=>`${CLASSES[i]} ${integer(count)}`).join(" · ")}</p>
    </div>}
    <div className="review-table-scroll" role="region" aria-label="Direction scores by move and starting price" tabIndex={0}>
      <table className="review-table review-heatmap review-direction-grid">
        <thead><tr><th scope="col" rowSpan={2}>Actual move (bps)</th>
          {pricesV2.map(price=><th key={price} scope="colgroup" colSpan={4}>{price}</th>)}</tr>
          <tr>{pricesV2.flatMap(price=>["Precision","Recall","F1","F2"].map((metric,i)=>
            <th key={price+metric} scope="col" className={i===0?"review-direction-band":undefined}
              aria-label={`${price} ${metric}`}>{metric}</th>))}</tr></thead>
        <tbody>{names.map((move,mi)=>{
          const cls = actualClass(mi);
          const edge = mi===CENTER-1 || mi===CENTER+2;
          return <tr key={move} className={edge?"review-direction-boundary":undefined} data-direction={CLASSES[cls]}>
            <th scope="row">{cls===1 && <strong>Flat · </strong>}{move}</th>
            {bands.map(({matrix,bins},price)=>{
              const counts = bins[mi];
              const tp = counts[cls], n = sum(counts), fn = n-tp;
              const fp = matrix.reduce((total,row,i)=>total+(i!==cls ? row[cls] : 0),0);
              const picked = bucket?.move===mi && bucket.price===price;
              return <Group key={price} precision={n ? ratio(tp,tp+fp) : undefined}
                recall={ratio(tp,n)} f1={n ? ratio(2*tp,2*tp+fp+fn) : undefined}
                f2={n ? ratio(5*tp,5*tp+fp+4*fn) : undefined}
                title={`${pricesV2[price]} · ${move} bps · ${integer(n)} pairs · TP ${tp}, FN ${fn}, FP ${fp}`}
                picked={picked} onSelect={()=>setBucket(picked ? null : {price,move:mi})}/>
            })}
          </tr>;
        })}</tbody>
      </table>
    </div>
    <p className="review-muted">Scores are percentages. Each row measures its actual direction against the other two actual classes in the same price band.
      Recall uses the row’s pairs. Precision and the F-scores also count false positives from those other classes.
      F2 weights missed moves more heavily than false alarms.</p>
  </>;
}

function Group({precision,recall,f1,f2,title,picked,onSelect}: {
  precision?: number; recall?: number; f1?: number; f2?: number;
  title: string; picked: boolean; onSelect: ()=>void;
}) {
  return <>{[precision,recall,f1,f2].map((score,index)=>{
    const className = `review-direction-cell${score===undefined?" is-empty":""}${index===0?" review-direction-band":""}`;
    const style = score===undefined ? undefined : {"--review-direction-score":`${score}%`} as CSSProperties;
    return <td key={index} className={className} style={style} data-picked={picked || undefined} title={title}>
      {index===1 ? <button type="button" aria-label={`Recall ${number(recall,1)}%. ${title}`}
        disabled={recall===undefined} aria-pressed={picked} onClick={onSelect}>{number(recall,1)}</button>
        : number(score,1)}
    </td>;
  })}</>;
}
