"use client";

import { useCallback, useEffect, useId, useMemo, useRef, useState, type PointerEvent, type ReactNode } from "react";
import { chartBounds, nearestChartIndex } from "@/components/charts/chartPerformanceUtils";
import { formatChartCompact } from "@/components/charts/chartFormatters";
import { MovableChartTooltip } from "./MovableChartTooltip";

export type WalnutLineSeries = { key: string; label: string; color: string; dashed?: boolean; areaColor?: string; areaGradient?: { top: string; bottom: string }; values: readonly number[] };
export type WalnutLinePoint = { label: string };

type Props = {
  data: readonly WalnutLinePoint[];
  series: readonly WalnutLineSeries[];
  ariaLabel: string;
  height?: number;
  width?: number;
  minValue?: number;
  axisFontSize?: number;
  alignEdgeLabels?: boolean;
  quarterlyProfile?: boolean;
  formatValue?: (value: number) => string;
  valueFormat?: "number" | "currencyCompact";
  renderTooltip?: (index: number) => ReactNode;
  draggableTooltip?: boolean;
};

const WIDTH = 1000;
const MARGIN = { top: 18, right: 84, bottom: 34, left: 64 };

export function WalnutLineChart({ data, series, ariaLabel, height = 320, width = WIDTH, minValue, axisFontSize = 11, alignEdgeLabels = false, quarterlyProfile = false, formatValue, valueFormat, renderTooltip, draggableTooltip = false }: Props) {
  const svgRef = useRef<SVGSVGElement>(null);
  const frame = useRef<number | null>(null);
  const latestIndex = useRef<number | null>(null);
  const [activeIndex, setActiveIndex] = useState<number | null>(null);
  const quarters = data.length === 8 && data.every(d => /^Q[1-4] [0-9]{4}$/.test(d.label));
  const [revealed, setRevealed] = useState(false);
  const [reducedMotion, setReducedMotion] = useState(false);
  const clipId = useId().replace(/:/g, "");
  const margin = quarterlyProfile ? { top: 14, right: 68, bottom: 30, left: 8 } : width === WIDTH ? MARGIN : { top: 14, right: 92, bottom: 34, left: 12 };
  const innerWidth = width - margin.left - margin.right;
  const innerHeight = height - margin.top - margin.bottom;
  const displayedValue = formatValue ?? (valueFormat === "currencyCompact" ? formatChartCompact : valueFormat === "number" ? (value: number) => new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(value) : (value: number) => String(value));

  useEffect(() => {
    const media = window.matchMedia("(prefers-reduced-motion: reduce)");
    const update = () => setReducedMotion(media.matches);
    update();
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  }, []);
  useEffect(() => {
    const timer = requestAnimationFrame(() => setRevealed(true));
    return () => cancelAnimationFrame(timer);
  }, []);
  useEffect(() => () => { if (frame.current !== null) cancelAnimationFrame(frame.current); }, []);

  const chart = useMemo(() => {
    if (data.length < 2 || series.length === 0) return null;
    const values = series.flatMap((item) => item.values).filter(Number.isFinite);
    if (values.length === 0) return null;
    const padded = chartBounds(values);
    const valueMax = Math.max(...values);
    const bounds = minValue === undefined ? padded : (() => { const minimum = minValue; const maximum = Math.max(valueMax, minimum + 1); const padding = Math.max((maximum - minimum) * 0.08, 1); const max = maximum + padding; return { min: minimum, max, range: max - minimum }; })();
    const xValues = data.map((_, index) => margin.left + (index / Math.max(data.length - 1, 1)) * innerWidth);
    const yFor = (value: number) => margin.top + innerHeight - ((value - bounds.min) / bounds.range) * innerHeight;
    const crossesZero = quarterlyProfile && bounds.min < 0 && bounds.max > 0;
    const baseline = crossesZero ? yFor(0) : margin.top + innerHeight;
    const paths = series.map((item) => ({
      ...item,
      path: data.map((_, index) => `${xValues[index]},${yFor(item.values[index] ?? bounds.min)}`).join(" "),
      area: item.areaColor || item.areaGradient ? `${data.map((_, index) => `${xValues[index]},${yFor(item.values[index] ?? bounds.min)}`).join(" ")} ${xValues[xValues.length - 1]},${baseline} ${xValues[0]},${baseline}` : null,
      yFor,
    }));
    const yTicks = Array.from({ length: 5 }, (_, index) => ({
      y: margin.top + (index / 4) * innerHeight,
      value: bounds.max - (index / 4) * bounds.range,
    }));
    const tickIndexes = quarters && (quarterlyProfile ? width >= 600 : width === WIDTH) ? data.map((_, index) => index) : [...new Set([0, Math.floor((data.length - 1) / 3), Math.floor(((data.length - 1) * 2) / 3), data.length - 1])];
    return { xValues, yFor, paths, yTicks, tickIndexes, zero: crossesZero ? baseline : null };
  }, [data, quarters, quarterlyProfile, width, innerHeight, innerWidth, margin.left, margin.top, minValue, series]);

  const scheduleIndex = useCallback((clientX: number) => {
    const svg = svgRef.current;
    if (!svg || !chart) return;
    const rect = svg.getBoundingClientRect();
    const localX = ((clientX - rect.left) / Math.max(rect.width, 1)) * width;
    const index = nearestChartIndex(chart.xValues, Math.max(margin.left, Math.min(width - margin.right, localX)));
    if (index < 0) return;
    latestIndex.current = index;
    if (frame.current !== null) return;
    frame.current = requestAnimationFrame(() => {
      frame.current = null;
      setActiveIndex(latestIndex.current);
    });
  }, [chart, margin.left, margin.right, width]);

  const handlePointerDown = (event: PointerEvent<SVGSVGElement>) => {
    if (event.pointerType !== "mouse") event.currentTarget.setPointerCapture(event.pointerId);
    scheduleIndex(event.clientX);
  };
  const active = activeIndex == null || !chart ? null : { index: activeIndex, x: chart.xValues[activeIndex] };
  if (!chart) return <div className="flex items-center justify-center text-sm text-slate-400" style={{ height }}>Not enough data points to draw a curve yet.</div>;

  return (
    <div className="relative" onKeyDown={(event) => {
      if (event.key === "Escape") setActiveIndex(null);
      if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
        event.preventDefault();
        const step = event.key === "ArrowLeft" ? -1 : 1;
        setActiveIndex((current) => {
          if (quarterlyProfile && current === null) return step < 0 ? data.length - 1 : 0;
          return Math.max(0, Math.min(data.length - 1, (current ?? 0) + step));
        });
      }
    }}>
      <svg ref={svgRef} viewBox={`0 0 ${width} ${height}`} className={quarterlyProfile ? "w-full focus-visible:outline-emerald-300" : "w-full outline-none"} style={{ height, touchAction: "pan-y" }} role="img" aria-label={ariaLabel} tabIndex={0}
        onBlur={quarterlyProfile ? () => setActiveIndex(null) : undefined} onPointerDown={handlePointerDown} onPointerMove={(event) => scheduleIndex(event.clientX)} onPointerLeave={(event) => { if (!draggableTooltip && event.pointerType === "mouse") setActiveIndex(null); }}>
        <defs><clipPath id={clipId}><rect x={margin.left} y={margin.top} width={innerWidth} height={innerHeight} /></clipPath>{series.map((item) => item.areaGradient ? <linearGradient key={`${item.key}-gradient`} id={`${clipId}-${item.key}-gradient`} x1="0" x2="0" y1="0" y2="1"><stop stopColor={item.areaGradient.top} /><stop offset="1" stopColor={item.areaGradient.bottom} /></linearGradient> : null)}</defs>
        {chart.yTicks.map((tick) => <g key={tick.y}><line x1={margin.left} x2={width - margin.right} y1={tick.y} y2={tick.y} stroke="rgba(148,163,184,0.12)" /><text x={width - margin.right + 8} y={tick.y + 4} className="fill-slate-300/65 tabular-nums" fontSize={axisFontSize}>{displayedValue(tick.value)}</text></g>)}
        {chart.tickIndexes.map((index) => <g key={index}><line x1={chart.xValues[index]} x2={chart.xValues[index]} y1={margin.top} y2={height - margin.bottom} stroke="rgba(148,163,184,0.08)" /><text x={chart.xValues[index]} y={height - 10} textAnchor={(alignEdgeLabels || quarters) && index === 0 ? "start" : (alignEdgeLabels || quarters) && index === data.length - 1 ? "end" : "middle"} className="fill-slate-400" fontSize={axisFontSize}>{quarters && width !== WIDTH ? data[index].label.replace(" 20", " '") : data[index].label}</text></g>)}
        {chart.zero != null && <line x1={margin.left} x2={width - margin.right} y1={chart.zero} y2={chart.zero} stroke="#64748b" strokeDasharray="3 4" />}
        <g className={quarterlyProfile ? "walnut-quarter-reveal" : undefined} clipPath={`url(#${clipId})`} style={{ clipPath: quarters || reducedMotion || revealed ? "inset(0 0 0 0)" : "inset(0 100% 0 0)", transition: reducedMotion ? "none" : "clip-path 560ms cubic-bezier(.22,1,.36,1)" }}>
          {chart.paths.map((item) => item.area ? <polygon key={`${item.key}-area`} points={item.area} fill={item.areaGradient ? `url(#${clipId}-${item.key}-gradient)` : item.areaColor} /> : null)}
          {chart.paths.map((item) => <polyline key={item.key} fill="none" stroke={item.color} strokeDasharray={item.dashed ? "6 4" : undefined} strokeWidth={item.dashed ? 2 : 2.8} strokeLinecap="round" strokeLinejoin="round" vectorEffect="non-scaling-stroke" points={item.path} />)}
          {quarters && chart.paths.map(item => item.values.map((v, i) =>
            <circle key={item.key + i} cx={chart.xValues[i]} cy={item.yFor(v)} r={width === WIDTH ? 3.5 : 4} fill={item.color} />
          ))}
        </g>
        {active ? <><line x1={active.x} x2={active.x} y1={margin.top} y2={height - margin.bottom} stroke="rgba(167,243,208,0.3)" strokeWidth="1.2" />{chart.paths.map((item) => <circle key={item.key} cx={active.x} cy={item.yFor(item.values[active.index] ?? 0)} r={item.dashed ? 3.2 : 4} fill={item.color} stroke="rgba(2,6,23,.8)" strokeWidth="1.2" />)}</> : null}
      </svg>
      {active ? draggableTooltip ? <MovableChartTooltip anchor={active.x / width * 100} height={height} onClose={() => { if (frame.current !== null) { cancelAnimationFrame(frame.current); frame.current = null; } setActiveIndex(null); }}>{renderTooltip ? renderTooltip(active.index) : <DefaultTooltip label={data[active.index].label} series={series} index={active.index} formatValue={displayedValue} />}</MovableChartTooltip> : <div className="pointer-events-none absolute top-4 z-10 w-56 rounded-2xl border border-white/10 bg-slate-950/95 px-3 py-3 text-sm shadow-xl" style={{ left: `clamp(12px, calc(${((active.x / width) * 100).toFixed(2)}% + 12px), calc(100% - 15rem))` }}>{renderTooltip ? renderTooltip(active.index) : <DefaultTooltip label={data[active.index].label} series={series} index={active.index} formatValue={displayedValue} />}</div> : null}
      <span className="sr-only">Use left and right arrow keys to inspect chart values. Touch and drag across the chart to scrub values.</span>
    </div>
  );
}

function DefaultTooltip({ label, series, index, formatValue }: { label: string; series: readonly WalnutLineSeries[]; index: number; formatValue: (value: number) => string }) {
  return <><div className="text-xs uppercase tracking-[0.18em] text-slate-500">{label}</div><div className="mt-3 space-y-2">{series.map((item) => <div key={item.key} className="flex items-center justify-between gap-3"><span className="text-slate-400">{item.label}</span><span className="font-semibold tabular-nums text-slate-100">{formatValue(item.values[index] ?? 0)}</span></div>)}</div></>;
}
