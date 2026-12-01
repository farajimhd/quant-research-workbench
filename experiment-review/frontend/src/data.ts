import { useEffect, useRef, useState } from "react";

export type Run = {
  id: string; name: string; family: string; state: string; stage?: string; step?: number;
  saved?: number; updated?: number; indexed: number; journal_bytes: number; rejected: number;
  dataset?: string; revision?: string; pass_index?: number; passes?: number; fraction?: number;
  rate?: number; pass_eta?: number; origins?: number; progress_unit?: "bars" | "origins";
};
export type Evaluation = { id: string; scope: string; step?: number; origins?: number; sessions?: number; loss?: number };
export type Report = Record<string, number | string | null>;
export type Points = [number, number][];
export type Detail = { available: boolean; truncated: boolean; schema?: string; step?: number | null;
  rows: Record<string, string | number | null>[] };

export function useLocal<T>(key: string, initial: T) {
  const [value, set] = useState<T>(() => {
    try { return JSON.parse(localStorage.getItem(key) ?? "null") ?? initial; }
    catch { return initial; }
  });
  useEffect(() => { localStorage.setItem(key, JSON.stringify(value)); }, [key, value]);
  return [value, set] as const;
}

export function useRead<T>(url: string | null, interval = 0, retainKey?: string) {
  const [result, set] = useState<{ url: string; retainKey?: string; data?: T; error?: string }>();
  const resultRef = useRef(result);
  resultRef.current = result;
  useEffect(() => {
    if (!url) return;
    const controller = new AbortController();
    let timer: number | undefined;
    const read = async () => {
      try {
        const response = await fetch(url, { signal: controller.signal, cache: "no-store" });
        if (!response.ok) {
          const problem = await response.json().catch(() => ({})) as { error?: string };
          throw Error(problem.error ?? "Experiment data is unavailable");
        }
        const data = await response.json() as T;
        if (!controller.signal.aborted) set({ url, retainKey, data });
      } catch (e) {
        const previous = resultRef.current;
        if (!controller.signal.aborted) set({ url, retainKey,
          data: previous?.url === url || (retainKey !== undefined && previous?.retainKey === retainKey) ? previous?.data : undefined,
          error: e instanceof Error ? e.message : "Read failed" });
      } finally {
        if (interval && !controller.signal.aborted) timer = window.setTimeout(read, interval);
      }
    };
    void read();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [url, interval, retainKey]);
  return result && (result.url === url || (retainKey !== undefined && result.retainKey === retainKey))
    ? result : { data: undefined, error: undefined };
}

export const integer = (n?: number | null) => typeof n === "number" ? n.toLocaleString() : "—";
export const number = (n?: number | null, digits = 2) => typeof n === "number"
  ? n.toLocaleString(undefined, { maximumFractionDigits: digits }) : "—";
export const value = (r: Report | undefined, key: string) => typeof r?.[key] === "number" ? r[key] as number : undefined;

export const pricesV2 = ["<$1", "$1–5", "$5–20", "$20–100", "$100–250", "$250–500", "$500–1k", "$1k+"];
export const edgeBps = [0, 1, 5, 10, 25, 50, 100, 200, 500, 1000, 2000, 5000];
const positive = edgeBps.slice(1).map((edge, i) => `+${edgeBps[i]} to +${edge}`);
const negative = edgeBps.slice(1).map((edge, i) => `−${edge} to −${edgeBps[i]}`).reverse();
export const movesV2 = ["<−5000", ...negative, "Exact flat", ...positive, ">+5000"];
export const movesV1 = ["<−200","−200 to −100","−100 to −50","−50 to −25","−25 to −10","−10 to −5",
  "−5 to −1","±1","+1 to +5","+5 to +10","+10 to +25","+25 to +50","+50 to +100","+100 to +200",">+200"];
