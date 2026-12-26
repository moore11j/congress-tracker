"use client";

import { useEffect, useRef, useState } from "react";
import { WalnutLineChart } from "@/components/charts/WalnutLineChart";

type Point = { label: string; value: number; reporters?: number };
const tones = { mint: "#55e3b0", rose: "#fb7185", blue: "#60a5fa", amber: "#fbbf24" };
const dollars = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 2, minimumFractionDigits: 0 });
const counts = new Intl.NumberFormat("en-US");

export function HoldingsTrend({ label, points, tone, count = false, hero = false }: {
  label: string;
  points: Point[];
  tone: keyof typeof tones;
  count?: boolean;
  hero?: boolean;
}) {
  const container = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(hero ? 800 : 320);
  useEffect(() => {
    const element = container.current;
    if (!element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry.contentRect.width) setWidth(Math.max(286, Math.round(entry.contentRect.width)));
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const color = tones[tone];
  const exact = (point: Point) => (count ? counts : dollars).format(point.value);
  const values = points.map(point => point.value);
  return <div ref={container} className="min-w-0">
    <WalnutLineChart quarterlyProfile data={points} ariaLabel={label + " by quarter"}
      width={width} height={hero ? 186 : 164} axisFontSize={11}
      valueFormat={count ? "number" : "currencyCompact"}
      series={[{ key: "holdings", label, values, color, areaColor: color + "33" }]}
      renderTooltip={index => <div className="space-y-1" aria-live="polite">
        <p className="text-xs text-slate-300">{points[index].label} · {label}</p>
        <p className="font-semibold tabular-nums text-white">{exact(points[index])}</p>
        {points[index].reporters != null && <p className="text-xs text-slate-300">{counts.format(points[index].reporters)} managers</p>}
      </div>} />
    <ol className="sr-only" aria-label={label + " quarterly values"}>
      {points.map(point => <li key={point.label}>{point.label} · {exact(point)}
        {point.reporters != null && " · " + counts.format(point.reporters) + " managers"}</li>)}
    </ol>
  </div>;
}
