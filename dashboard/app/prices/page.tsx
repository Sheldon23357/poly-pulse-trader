"use client";

import { Activity, ArrowLeft, RefreshCw } from "lucide-react";
import { startTransition, useEffect, useMemo, useState } from "react";

type PricePoint = { time: string; stamp: number; price: string };
type PriceSeries = {
  asset: string;
  seconds: number;
  generated_at: string;
  latest: {
    chainlink: { price: string; time: string | null; age_seconds: number | null };
    binance: { price: string; time: string | null; age_seconds: number | null };
  };
  series: { chainlink: PricePoint[]; binance: PricePoint[] };
  status?: {
    connected?: boolean;
    binance_message_age_seconds?: number | null;
    chainlink_message_age_seconds?: number | null;
    last_error?: string | null;
  };
};

const assets = ["btc", "eth", "sol", "xrp"] as const;
const windows = [
  { label: "5m", seconds: 300 },
  { label: "30m", seconds: 1800 },
  { label: "2h", seconds: 7200 },
];

const priceText = (value: string | number | undefined) => {
  const price = Number(value ?? 0);
  if (!Number.isFinite(price) || price <= 0) return "--";
  return new Intl.NumberFormat("en-US", {
    maximumFractionDigits: price >= 100 ? 2 : price >= 1 ? 4 : 6,
    minimumFractionDigits: price >= 100 ? 2 : price >= 1 ? 2 : 4,
  }).format(price);
};
const timeText = (value: string | null | undefined) => value ? new Date(value).toLocaleTimeString("zh-CN", { hour12: false }) : "--";
const ageText = (value: number | null | undefined) => value === null || value === undefined ? "--" : `${value.toFixed(value < 10 ? 1 : 0)}s`;
const bpsText = (value: number | null) => value === null || !Number.isFinite(value) ? "--" : `${value >= 0 ? "+" : ""}${value.toFixed(2)} bp`;
const clamp = (value: number, min: number, max: number) => Math.min(max, Math.max(min, value));

async function api<T>(path: string): Promise<T> {
  const response = await fetch(path);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || "请求失败");
  return body as T;
}

export default function PricesPage() {
  const [asset, setAsset] = useState<(typeof assets)[number]>("btc");
  const [seconds, setSeconds] = useState(1800);
  const [series, setSeries] = useState<PriceSeries | null>(null);
  const [feedMode, setFeedMode] = useState<"sse" | "poll" | "reconnect">("reconnect");
  const [error, setError] = useState("");

  useEffect(() => {
    if (typeof EventSource === "undefined") {
      setFeedMode("poll");
      return undefined;
    }
    const stream = new EventSource(`/api/live/prices/stream?asset=${asset}&seconds=${seconds}`);
    stream.addEventListener("prices", (event) => {
      try {
        const next = JSON.parse((event as MessageEvent<string>).data) as PriceSeries;
        startTransition(() => {
          setSeries(next);
          setFeedMode("sse");
          setError("");
        });
      } catch {
        setFeedMode("reconnect");
      }
    });
    stream.onerror = () => setFeedMode("reconnect");
    return () => stream.close();
  }, [asset, seconds]);

  useEffect(() => {
    if (feedMode === "sse") return undefined;
    let cancelled = false;
    const refresh = async () => {
      try {
        const next = await api<PriceSeries>(`/api/live/prices?asset=${asset}&seconds=${seconds}`);
        if (!cancelled) {
          setSeries(next);
          setError("");
        }
      } catch (cause) {
        if (!cancelled) setError(cause instanceof Error ? cause.message : "价格接口不可用");
      }
    };
    void refresh();
    const timer = window.setInterval(() => void refresh(), 500);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [asset, seconds, feedMode]);

  const chart = useMemo(() => {
    const width = 960;
    const height = 430;
    const padX = 44;
    const padY = 34;
    const chainlink = (series?.series.chainlink ?? [])
      .map((point) => ({ time: Date.parse(point.time), price: Number(point.price) }))
      .filter((point) => Number.isFinite(point.time) && Number.isFinite(point.price) && point.price > 0);
    const binance = (series?.series.binance ?? [])
      .map((point) => ({ time: Date.parse(point.time), price: Number(point.price) }))
      .filter((point) => Number.isFinite(point.time) && Number.isFinite(point.price) && point.price > 0);
    const all = [...chainlink, ...binance];
    if (all.length < 2) return { width, height, chainlinkLine: "", binanceLine: "", min: 0, max: 0, lastChainlink: null as null | { x: number; y: number }, lastBinance: null as null | { x: number; y: number } };
    const timeMin = Math.min(...all.map((point) => point.time));
    const timeMax = Math.max(...all.map((point) => point.time));
    let min = Math.min(...all.map((point) => point.price));
    let max = Math.max(...all.map((point) => point.price));
    if (min === max) {
      const pad = Math.max(0.0001, min * 0.0005);
      min -= pad;
      max += pad;
    } else {
      const pad = (max - min) * 0.16;
      min -= pad;
      max += pad;
    }
    const xFor = (stamp: number) => padX + ((stamp - timeMin) / Math.max(1, timeMax - timeMin)) * (width - padX * 2);
    const yFor = (price: number) => padY + ((max - price) / Math.max(0.0000001, max - min)) * (height - padY * 2);
    const lineFor = (points: typeof chainlink) => points.map((point) => `${clamp(xFor(point.time), padX, width - padX).toFixed(1)},${clamp(yFor(point.price), padY, height - padY).toFixed(1)}`).join(" ");
    const dotFor = (points: typeof chainlink) => {
      const point = points.at(-1);
      return point ? { x: clamp(xFor(point.time), padX, width - padX), y: clamp(yFor(point.price), padY, height - padY) } : null;
    };
    return { width, height, chainlinkLine: lineFor(chainlink), binanceLine: lineFor(binance), min, max, lastChainlink: dotFor(chainlink), lastBinance: dotFor(binance) };
  }, [series]);

  const chainlinkLatest = Number(series?.latest.chainlink.price ?? 0);
  const binanceLatest = Number(series?.latest.binance.price ?? 0);
  const basis = chainlinkLatest > 0 && binanceLatest > 0 ? (binanceLatest / chainlinkLatest - 1) * 10000 : null;

  return <main className="bot-shell price-page">
    <header className="topbar">
      <a className="nav-link" href="/"><ArrowLeft size={16} />交易页</a>
      <div className="brand"><span className="brand-icon"><Activity size={18} /></span><span>Oracle Compare</span><b>Chainlink / Binance</b></div>
      <div className={feedMode === "sse" ? "feed-status active" : "feed-status"}><i />{feedMode === "sse" ? "SSE 实时" : "重连中"}</div>
    </header>

    <section className="price-console">
      <div className="price-controls">
        <div className="asset-tabs">{assets.map((item) => <button className={item === asset ? "active" : ""} type="button" key={item} onClick={() => setAsset(item)}>{item.toUpperCase()}</button>)}</div>
        <div className="window-tabs">{windows.map((item) => <button className={item.seconds === seconds ? "active" : ""} type="button" key={item.seconds} onClick={() => setSeconds(item.seconds)}>{item.label}</button>)}</div>
        <button className="icon-button" type="button" title="刷新" aria-label="刷新" onClick={() => setFeedMode("poll")}><RefreshCw size={16} /></button>
      </div>

      {error && <div className="alert error">{error}</div>}

      <div className="price-metrics">
        <div><span>Chainlink</span><strong>{priceText(series?.latest.chainlink.price)}</strong><small>{timeText(series?.latest.chainlink.time)} · age {ageText(series?.latest.chainlink.age_seconds)}</small></div>
        <div><span>Binance</span><strong>{priceText(series?.latest.binance.price)}</strong><small>{timeText(series?.latest.binance.time)} · age {ageText(series?.latest.binance.age_seconds)}</small></div>
        <div><span>Basis</span><strong className={basis !== null && basis >= 0 ? "positive" : "negative"}>{bpsText(basis)}</strong><small>Binance / Chainlink - 1</small></div>
        <div><span>样本</span><strong>{series ? `${series.series.chainlink.length} / ${series.series.binance.length}` : "--"}</strong><small>CL / BN · {timeText(series?.generated_at)}</small></div>
      </div>

      <section className="dual-price-chart">
        <div className="chart-legend"><span className="chainlink-dot">Chainlink</span><span className="binance-dot">Binance</span></div>
        <svg viewBox={`0 0 ${chart.width} ${chart.height}`} preserveAspectRatio="none" role="img" aria-label={`${asset.toUpperCase()} Chainlink 和 Binance 实时价格`}>
          {[0.2, 0.4, 0.6, 0.8].map((ratio) => <line className="price-grid-line" key={ratio} x1="44" x2={chart.width - 44} y1={ratio * chart.height} y2={ratio * chart.height} />)}
          {chart.chainlinkLine && <polyline className="oracle-line chainlink-line" points={chart.chainlinkLine} />}
          {chart.binanceLine && <polyline className="oracle-line binance-line" points={chart.binanceLine} />}
          {chart.lastChainlink && <circle className="oracle-dot chainlink-last" cx={chart.lastChainlink.x} cy={chart.lastChainlink.y} r="5" />}
          {chart.lastBinance && <circle className="oracle-dot binance-last" cx={chart.lastBinance.x} cy={chart.lastBinance.y} r="5" />}
        </svg>
        <div className="price-scale"><span>{priceText(chart.max)}</span><span>{priceText(chart.min)}</span></div>
        {!chart.chainlinkLine && !chart.binanceLine && <div className="chart-empty">正在等待价格样本。</div>}
      </section>
    </section>
  </main>;
}
