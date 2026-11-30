import type { IPrimitivePaneRenderer, IPrimitivePaneView, ISeriesPrimitive, Time } from "lightweight-charts";

export type ForecastOHLC = {
  time: number;
  open: number | null;
  high: number | null;
  low: number | null;
  close: number | null;
};

export function hasInconsistentRange({open,high,low,close}: ForecastOHLC) {
  return (high!==null && low!==null && high<low)
    || [open,close].some(price=>price!==null && (
      (high!==null && high<price) || (low!==null && low>price)));
}

type Attachment = Parameters<NonNullable<ISeriesPrimitive<Time>["attached"]>>[0];
export type ForecastCandleColors = Record<"up" | "down" | "neutral", {fill: string; border: string; wick: string}>;

export class ForecastCandleOverlay implements ISeriesPrimitive<Time> {
  private attachment: Attachment | null = null;
  private candles: readonly ForecastOHLC[] = [];
  private colors: ForecastCandleColors | null = null;

  private readonly renderer: IPrimitivePaneRenderer = {
    draw: target => {
      if (!this.attachment || !this.colors) return;
      const {chart,series} = this.attachment;
      const colors = this.colors;
      const scale = chart.timeScale();
      target.useMediaCoordinateSpace(({context:ctx,mediaSize})=>{
        // Follow the live horizontal scale so the forecast stays readable
        // over the observed candle when the user zooms in.
        const width = Math.max(1, scale.options().barSpacing * 0.72);
        const y = (value: number | null) => value===null ? null : series.priceToCoordinate(value);
        ctx.save();
        for (const candle of this.candles) {
          const x = scale.timeToCoordinate(candle.time as Time);
          if (x===null || x < -width || x > mediaSize.width+width) continue;
          const open = y(candle.open), high = y(candle.high), low = y(candle.low), close = y(candle.close);
          const inconsistent = hasInconsistentRange(candle);
          const direction = candle.open===null || candle.close===null || candle.open===candle.close
            ? "neutral" : candle.close>candle.open ? "up" : "down";
          const color = colors[direction];
          if (high!==null || low!==null) {
            ctx.strokeStyle = color.wick;
            ctx.setLineDash(inconsistent ? [2,2] : []);
            ctx.beginPath();
            if (high!==null && low!==null) {
              ctx.moveTo(x,high);
              ctx.lineTo(x,low);
            }
            // Mark the exact extrema when the range cannot be drawn as an ordinary wick.
            if (high!==null && (inconsistent || low===null)) {
              ctx.moveTo(x,high);
              ctx.lineTo(x+width/2,high);
            }
            if (low!==null && (inconsistent || high===null)) {
              ctx.moveTo(x-width/2,low);
              ctx.lineTo(x,low);
            }
            ctx.stroke();
            ctx.setLineDash([]);
          }
          if (open!==null && close!==null) {
            const top = Math.min(open,close);
            const height = Math.max(1,Math.abs(open-close));
            ctx.fillStyle = color.fill;
            ctx.fillRect(x-width/2,top,width,height);
            ctx.strokeStyle = color.border;
            ctx.strokeRect(x-width/2,top,width,height);
          } else if (close!==null) {
            ctx.fillStyle = color.border;
            ctx.beginPath();
            ctx.arc(x,close,2,0,2*Math.PI);
            ctx.fill();
          }
        }
        ctx.restore();
      });
    },
  };

  private readonly views: IPrimitivePaneView[] = [{ renderer:()=>this.renderer, zOrder:()=>"top" }];

  attached(attachment: Attachment) {
    this.attachment = attachment;
  }

  detached() {
    this.attachment = null;
  }

  paneViews() {
    return this.views;
  }

  setData(candles: readonly ForecastOHLC[], colors: ForecastCandleColors) {
    this.candles = candles;
    this.colors = colors;
    this.attachment?.requestUpdate();
  }

  autoscaleInfo(start: number, end: number) {
    const scale = this.attachment?.chart.timeScale();
    if (!scale) return null;
    let minValue = Infinity, maxValue = -Infinity;
    for (const candle of this.candles) {
      const index = scale.timeToIndex(candle.time as Time);
      if (index===null || index<start || index>end) continue;
      for (const price of [candle.open,candle.high,candle.low,candle.close]) {
        if (price===null) continue;
        minValue = Math.min(minValue,price);
        maxValue = Math.max(maxValue,price);
      }
    }
    return Number.isFinite(minValue) ? {priceRange:{minValue,maxValue}} : null;
  }
}
