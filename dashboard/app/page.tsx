"use client";

import { AlertTriangle, Bot, CirclePause, Gauge, LoaderCircle, Play, RefreshCw } from "lucide-react";
import { startTransition, useCallback, useEffect, useMemo, useState } from "react";
import type { CSSProperties } from "react";

type Event = { time: string; event: string; detail: string };
type VariantStat = { variant: string; wins: number | null; losses: number | null; pnl: number | string };
type SimulationRound = { epoch: number; interval: string; started_at: string; signals: number; real_signals?: number; paper_signals?: number; trade_mode?: "real" | "paper" | "mixed"; wins: number; losses: number; cost: string; pnl: string; roi: string };
type SimulationSummary = { notional_usdc: string; signals: number; wins: number; losses: number; win_rate: string; cost: string; pnl: string; roi: string; recent_rounds: SimulationRound[] };
type RealPnlPoint = { time: string; pnl: string; asset?: string; outcome?: string; trade_pnl?: string; price?: string; shares?: string };
type RealPnlCurve = { window_hours: number; started_at: string; ended_at: string; total_pnl: string; trade_count: number; wins: number; losses: number; points: RealPnlPoint[] };
type NetworkProxy = { enabled: boolean; configured_url: string; active_url: string; no_proxy?: string };
type MarketSide = { bid: string; ask: string; depth: string; token_id?: string };
type MarketSnapshot = {
  status: "live" | "unavailable"; source?: "websocket" | "fast_book" | "price_api" | "rest_seed"; reason?: string; remaining?: number;
  duration_seconds?: number; start_at?: string; end_at?: string; slug?: string;
  price_ready?: boolean; momentum_ready?: boolean;
  spot?: string; binance_spot?: string; predicted_spot?: string; start_spot?: string; move_open_bps?: string; predicted_move_open_bps?: string; prediction_basis_bps?: string; prediction_basis_pairs?: number; prediction_lead_seconds?: string; move_15s_bps?: string; move_60s_bps?: string; move_180s_bps?: string; volatility_bps?: string; confidence?: string; required_confidence?: string; edge?: string; min_edge?: string;
  model_up_probability?: string; model_down_probability?: string; model_base_up_probability?: string; model_empirical_up_probability?: string | null; model_sample_count?: number; model_scope?: string;
  up?: MarketSide; down?: MarketSide; eligible?: boolean; decision?: string; strategy_leg?: "open_line" | "tail_lottery" | "dexter_predictor"; quote_refreshed_at?: string;
};
type OrderRow = { asset: string; outcome: string; price: string; ui_price?: string; book_price?: string; actual_price?: string; filled_shares?: string; edge?: string; decision: string; status: string; result?: string; pnl?: string; pnl_source?: string; kind?: "state" | "trigger"; epoch?: number; interval?: string; updated_at: string };
type OrderSummary = { signals: number; wins: number; losses: number; pending: number; pnl: string; result_source?: "online" | "local_estimate" | "mixed" };
type OrderSection = { key: string; title: string; epoch: number; started_at: string; orders: OrderRow[]; summary?: OrderSummary };
type ManualBuyResponse = { accepted: boolean; status?: AdaptiveStatus; price: string; ui_price?: string; book_price?: string; shares: string; result?: { error?: string; message?: string } };
type LeadCalibration = {
  running?: boolean;
  last_calibrated_at?: string | null;
  last_error?: string | null;
  params?: Record<string, string>;
  latest?: Record<string, { accepted?: boolean; note?: string; sample_count?: number; basis_mad_bps?: string; lead_seconds?: string }>;
};
type AdaptiveStatus = {
  running: boolean; strategy_name: string; notional_usdc: string; max_notional_usdc: string; max_session_loss_usdc: string;
  live_eligible: boolean; last_scan_at: string | null; last_error: string | null;
  snapshot: { window?: string; remaining?: number; variant?: string; generated_at?: string; served_at?: string; markets?: Record<string, MarketSnapshot>; orders?: OrderRow[] };
  manual_orders?: OrderRow[];
  order_sections?: OrderSection[];
  events: Event[]; active_trade: { outcome: string; variant: string; price: string; shares: string; created_at: string } | null;
  session_pnl: string; variant_stats: VariantStat[]; settlement_note: string; duration_minutes: number; stop_at: string | null;
  price_stream?: { connected: boolean; chainlink_assets: number; binance_assets: number; last_error?: string | null };
  network_proxy?: NetworkProxy;
  lead_calibration?: LeadCalibration;
  simulation_summary?: SimulationSummary;
  real_pnl_curve_24h?: RealPnlCurve;
};
type BridgeStatus = { available: boolean; armed: boolean; address: string | null };
type AccountSummary = { total_equity: string; position_value: string; position_count: number; today_order_count: number; today_realized_pnl: string; today_settlement_pnl?: string; today_redeemed_usdc?: string; as_of: string };
type ProxyResponse = { network_proxy: NetworkProxy; status?: AdaptiveStatus };

const money = (value: string | number | undefined) => new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 2 }).format(Number(value ?? 0));
const time = (value: string | null | undefined) => value ? new Date(value).toLocaleTimeString("zh-CN", { hour12: false }) : "-";
const pct = (value: string | number | undefined) => `${Math.round(Number(value ?? 0) * 100)}%`;
const durationText = (seconds: number) => `${Math.floor(seconds / 60)}:${String(Math.max(0, seconds % 60)).padStart(2, "0")}`;
const clamp = (value: number, min = 0, max = 100) => Math.min(max, Math.max(min, value));
const validPrice = (value: string | number | undefined) => {
  const price = Number(value ?? 0);
  return price > 0 && price < 1 ? price : null;
};
const displayCents = (value: string | number | undefined) => {
  const price = Number(value ?? 0);
  return price > 0 && price <= 1 ? `${Math.round(price * 100)}c` : "--";
};
const marketDuration = () => 300;
const remainingNow = (base: number | undefined, generatedAt: string | undefined, clock: number) => {
  const stamp = generatedAt ? Date.parse(generatedAt) : NaN;
  return typeof base === "number" && Number.isFinite(stamp) ? Math.max(0, base - Math.floor((clock - stamp) / 1000)) : 0;
};
const remainingTo = (endAt: string | undefined, clock: number) => {
  const end = endAt ? Date.parse(endAt) : NaN;
  return Number.isFinite(end) ? Math.max(0, Math.floor((end - clock) / 1000)) : 0;
};
const unixRoundRemaining = (clock: number, duration = 300) => {
  const seconds = Math.floor(clock / 1000);
  const elapsed = ((seconds % duration) + duration) % duration;
  return duration - elapsed;
};
const compactRemaining = (seconds: number) => String(Math.max(0, seconds));
const compactShares = (value: string | number | undefined) => {
  const shares = Number(value ?? 0);
  return Number.isFinite(shares) && shares > 0 ? shares.toFixed(2).replace(/\.?0+$/, "") : "";
};
const settledPnl = (row: OrderRow) => {
  const status = row.status || "";
  const isSettled = status.includes("胜") || status.includes("负") || status.includes("盈利") || status.includes("亏损");
  const pnl = Number(row.pnl);
  return isSettled && Number.isFinite(pnl) ? pnl : null;
};
const midPrice = (side?: MarketSide) => {
  const bid = validPrice(side?.bid);
  const ask = validPrice(side?.ask);
  if (bid !== null && ask !== null) return (bid + ask) / 2;
  return ask ?? bid;
};
const signedBps = (value: string | number | undefined, ready = true) => {
  if (!ready) return "--";
  const amount = Number(value ?? 0);
  return `${amount > 0 ? "+" : ""}${amount.toFixed(1)} bp`;
};
const hasNumericValue = (value: string | number | undefined) => value !== undefined && value !== "" && Number.isFinite(Number(value));
const resultSourceText = (source: OrderSummary["result_source"]) => source === "local_estimate" ? "本地估算" : source === "mixed" ? "混合结果" : "线上结果";
const isVisibleOrderRow = (row: OrderRow) => !(row.kind === "state" && row.status === "未触发");
const hasMeaningfulSummary = (summary?: OrderSummary) => Boolean(summary && (summary.signals > 0 || summary.wins > 0 || summary.losses > 0 || summary.pending > 0 || Number(summary.pnl) !== 0));
const sourceLabel = (source: MarketSnapshot["source"]) => source === "websocket" ? "WS" : source === "fast_book" ? "BOOK" : source === "price_api" ? "PRICE" : "REST";
const marketHealth = (market: MarketSnapshot, clock: number) => {
  if (market.status !== "live") return { text: "断开", className: "stale", title: market.reason || "market unavailable" };
  const stamp = Date.parse(market.quote_refreshed_at || "");
  const age = Number.isFinite(stamp) ? Math.max(0, (clock - stamp) / 1000) : null;
  if (age === null) {
    return { text: market.source === "rest_seed" ? "REST 无盘口" : "等待报价", className: "stale", title: "还没有收到盘口报价" };
  }
  const label = sourceLabel(market.source);
  const text = `${label} ${age < 1 ? age.toFixed(1) : Math.round(age)}s`;
  const className = age <= 2 && market.source !== "price_api" ? "healthy" : age <= 5 ? "degraded" : "stale";
  return { text, className, title: `报价源 ${label}，距上次刷新 ${age.toFixed(2)} 秒` };
};

async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, init);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || "请求失败");
  return body as T;
}

export default function Page() {
  const [adaptive, setAdaptive] = useState<AdaptiveStatus | null>(null);
  const [bridge, setBridge] = useState<BridgeStatus | null>(null);
  const [account, setAccount] = useState<AccountSummary | null>(null);
  const [notional, setNotional] = useState("5");
  const [duration, setDuration] = useState("60");
  const [busy, setBusy] = useState<"start" | "stop" | "scan" | null>(null);
  const [proxyBusy, setProxyBusy] = useState(false);
  const [manualBusy, setManualBusy] = useState<string | null>(null);
  const [error, setError] = useState("");
  const [clock, setClock] = useState(() => Date.now());
  const [serverOffsetMs, setServerOffsetMs] = useState(0);
  const [feedMode, setFeedMode] = useState<"sse" | "reconnect" | "poll">("reconnect");

  const syncServerClock = (status: AdaptiveStatus) => {
    const stamp = Date.parse(status.snapshot?.served_at || status.snapshot?.generated_at || "");
    if (Number.isFinite(stamp)) setServerOffsetMs(stamp - Date.now());
  };

  const refresh = useCallback(async () => {
    try {
      const [bot, health] = await Promise.all([api<AdaptiveStatus>("/api/live/adaptive/status"), api<BridgeStatus>("/api/live/health")]);
      syncServerClock(bot);
      setAdaptive(bot); setBridge(health); setError("");
    } catch (cause) { setError(cause instanceof Error ? cause.message : "无法连接本机执行桥"); }
  }, []);
  const refreshAccount = useCallback(async () => {
    try { setAccount(await api<AccountSummary>("/api/live/account-summary")); }
    catch { /* account summary is lower priority than the live quote loop */ }
  }, []);

  useEffect(() => {
    const initialRefresh = window.setTimeout(() => void refresh(), 0);
    if (typeof EventSource === "undefined") {
      const modeTimer = window.setTimeout(() => setFeedMode("poll"), 0);
      const timer = window.setInterval(() => void refresh(), 1000);
      return () => {
        window.clearTimeout(initialRefresh);
        window.clearTimeout(modeTimer);
        window.clearInterval(timer);
      };
    }
    const stream = new EventSource("/api/live/adaptive/stream");
    stream.addEventListener("status", (event) => {
      try {
        const next = JSON.parse((event as MessageEvent<string>).data) as AdaptiveStatus;
        syncServerClock(next);
        startTransition(() => {
          setAdaptive(next);
          setFeedMode("sse");
          setError("");
        });
      } catch {
        setFeedMode("reconnect");
      }
    });
    stream.onerror = () => setFeedMode("reconnect");
    return () => {
      window.clearTimeout(initialRefresh);
      stream.close();
    };
  }, [refresh]);
  useEffect(() => {
    if (feedMode === "sse") return undefined;
    const timer = window.setInterval(() => void refresh(), 1000);
    return () => window.clearInterval(timer);
  }, [feedMode, refresh]);
  useEffect(() => { void api<BridgeStatus>("/api/live/health").then(setBridge).catch(() => undefined); const timer = window.setInterval(() => void api<BridgeStatus>("/api/live/health").then(setBridge).catch(() => undefined), 5000); return () => window.clearInterval(timer); }, []);
  useEffect(() => {
    const initialRefresh = window.setTimeout(() => void refreshAccount(), 0);
    const timer = window.setInterval(() => void refreshAccount(), 10000);
    return () => {
      window.clearTimeout(initialRefresh);
      window.clearInterval(timer);
    };
  }, [refreshAccount]);
  useEffect(() => { const timer = window.setInterval(() => setClock(Date.now()), 1000); return () => window.clearInterval(timer); }, []);
  useEffect(() => {
    if (!adaptive?.running) return;
    setNotional(String(adaptive.notional_usdc || "5"));
    setDuration(String(adaptive.duration_minutes || 60));
  }, [adaptive?.running, adaptive?.notional_usdc, adaptive?.duration_minutes]);

  const command = async (kind: "start" | "stop" | "scan") => {
    setBusy(kind);
    try {
      const bot = await api<AdaptiveStatus>(`/api/live/adaptive/${kind}`, {
        method: "POST", headers: { "content-type": "application/json" },
        body: kind === "start" ? JSON.stringify({ notional_usdc: notional, duration_minutes: duration }) : "{}",
      });
      setAdaptive(bot); setError("");
    } catch (cause) { setError(cause instanceof Error ? cause.message : "执行失败"); }
    finally { setBusy(null); }
  };

  const toggleProxy = async () => {
    if (proxyBusy) return;
    const enabled = !Boolean(adaptive?.network_proxy?.enabled);
    setProxyBusy(true);
    try {
      const response = await api<ProxyResponse>("/api/live/network/proxy", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled }),
      });
      if (response.status) {
        syncServerClock(response.status);
        setAdaptive(response.status);
      } else {
        await refresh();
      }
      setError("");
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "代理切换失败");
    } finally {
      setProxyBusy(false);
    }
  };

  const manualBuy = async (asset: string, outcome: "UP" | "DOWN", side?: MarketSide) => {
    const ask = validPrice(side?.ask);
    if (!side?.token_id || ask === null || manualBusy) return;
    const key = `${asset}:${outcome}`;
    setManualBusy(key);
    try {
      const response = await api<ManualBuyResponse>("/api/live/adaptive/manual-buy", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ asset: asset.toUpperCase(), outcome, token_id: side.token_id, notional_usdc: notional, ui_ask: ask }),
      });
      if (response.status) setAdaptive(response.status);
      setError(response.accepted ? "" : response.result?.message || response.result?.error || "GTC 提交失败");
      void refreshAccount();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "手动下单失败");
    } finally {
      setManualBusy(null);
    }
  };

  const markets = useMemo(() => Object.entries(adaptive?.snapshot?.markets ?? {}), [adaptive]);
  const orderSections = useMemo<OrderSection[]>(() => {
    const rawSections = adaptive?.order_sections?.length
      ? adaptive.order_sections
      : [{ key: "current", title: "本轮", epoch: 0, started_at: adaptive?.snapshot?.generated_at ?? "", orders: adaptive?.snapshot?.orders ?? [] }];
    return rawSections
      .map((section) => ({ ...section, orders: section.orders.filter(isVisibleOrderRow) }))
      .filter((section) => section.orders.length > 0 || (section.key === "previous" && hasMeaningfulSummary(section.summary)));
  }, [adaptive]);
  const simulationRounds = adaptive?.simulation_summary?.recent_rounds ?? [];
  const events = adaptive?.events ?? [];
  const orderRowCount = orderSections.reduce((total, section) => total + section.orders.length, 0);
  const serverClock = clock + serverOffsetMs;
  const liveRemaining = useMemo(() => adaptive ? unixRoundRemaining(serverClock, 300) : 0, [adaptive, serverClock]);
  const roundProgress = Math.min(100, Math.max(0, ((300 - liveRemaining) / 300) * 100));
  const monitorRemaining = adaptive?.stop_at ? Math.max(0, Math.floor((Date.parse(adaptive.stop_at) - serverClock) / 1000)) : 0;
  const leadText = useMemo(() => {
    const params = adaptive?.lead_calibration?.params ?? {};
    const parts = ["btc", "eth", "sol", "xrp"].map((asset) => {
      const value = Number(params[asset]);
      return `${asset.toUpperCase()} ${Number.isFinite(value) ? value.toFixed(2) : "--"}s`;
    });
    return parts.join(" · ");
  }, [adaptive?.lead_calibration?.params]);
  const realCurve = adaptive?.real_pnl_curve_24h;
  const realPnlChart = useMemo(() => {
    const width = 640;
    const height = 176;
    const padX = 22;
    const padY = 18;
    const started = Date.parse(realCurve?.started_at || "");
    const ended = Date.parse(realCurve?.ended_at || "");
    const points = (realCurve?.points ?? [])
      .map((point) => ({ time: Date.parse(point.time), pnl: Number(point.pnl) }))
      .filter((point) => Number.isFinite(point.time) && Number.isFinite(point.pnl));
    if (!points.length || !Number.isFinite(started) || !Number.isFinite(ended) || ended <= started) {
      return { width, height, line: "", area: "", zeroY: height / 2, max: 0, min: 0, last: null as null | { x: number; y: number } };
    }
    const values = [...points.map((point) => point.pnl), 0];
    let min = Math.min(...values);
    let max = Math.max(...values);
    if (min === max) {
      const pad = Math.max(1, Math.abs(max) * 0.2);
      min -= pad;
      max += pad;
    }
    const xFor = (stamp: number) => padX + ((stamp - started) / (ended - started)) * (width - padX * 2);
    const yFor = (value: number) => padY + ((max - value) / (max - min)) * (height - padY * 2);
    const coords = points.map((point) => ({ x: clamp(xFor(point.time), padX, width - padX), y: clamp(yFor(point.pnl), padY, height - padY) }));
    const line = coords.map((point) => `${point.x.toFixed(1)},${point.y.toFixed(1)}`).join(" ");
    const zeroY = clamp(yFor(0), padY, height - padY);
    const area = coords.length ? `${coords[0].x.toFixed(1)},${zeroY.toFixed(1)} ${line} ${coords[coords.length - 1].x.toFixed(1)},${zeroY.toFixed(1)}` : "";
    return { width, height, line, area, zeroY, max, min, last: coords.at(-1) ?? null };
  }, [realCurve]);
  const proxyConfigured = Boolean(adaptive?.network_proxy?.configured_url);
  const proxyEnabled = Boolean(adaptive?.network_proxy?.enabled);
  const proxyTitle = proxyConfigured ? `${proxyEnabled ? "当前走代理" : "当前直连"}：${adaptive?.network_proxy?.configured_url}` : "未配置 DASHBOARD_PROXY_URL";

  return <main className="bot-shell">
    <header className="topbar">
      <div className="brand"><span className="brand-icon"><Bot size={18} /></span><span>Polymarket</span><b>5m Binance Target</b></div>
      <a className="nav-link" href="/prices">价格图</a>
      <div className={adaptive?.running ? "run-state active" : "run-state"}><i />{adaptive?.running ? "真实监测中" : "监测已暂停"}</div>
      <button className="icon-button" type="button" title="刷新状态" aria-label="刷新状态" onClick={() => void refresh()}><RefreshCw size={17} /></button>
    </header>

    <section className="account-header">
      <div><span>账户权益</span><strong>{account ? money(account.total_equity) : "-"}</strong></div>
      <div><span>持仓市值</span><strong>{account ? money(account.position_value) : "-"}</strong></div>
      <div><span>当前持仓</span><strong>{account?.position_count ?? "-"}</strong></div>
      <div><span>今日成交</span><strong>{account?.today_order_count ?? "-"}</strong></div>
      <div><span>今日结算收益</span><strong className={Number(account?.today_settlement_pnl ?? account?.today_realized_pnl) >= 0 ? "positive" : "negative"}>{account ? money(account.today_settlement_pnl ?? account.today_realized_pnl) : "-"}</strong></div>
      <div><span>今日赎回金额</span><strong>{account ? money(account.today_redeemed_usdc) : "-"}</strong></div>
      <time>数据更新 {time(account?.as_of)}</time>
    </section>

    {error && <div className="alert error"><AlertTriangle size={17} /><span>{error}</span></div>}
    <section className="command-deck">
      <div className="round-pod">
        <div className="round-meter" style={{ "--round-progress": `${roundProgress}%` } as CSSProperties}><strong>{adaptive ? `${liveRemaining}s` : "--"}</strong><span>本轮剩余</span></div>
        <div><span className="eyebrow">Binance Target · GTC</span><strong>BTC · ETH · SOL · XRP</strong><small>{adaptive?.running ? `监测倒计时 ${durationText(monitorRemaining)}` : "等待启动"}</small></div>
      </div>
      <div className="status-matrix">
        <div><span>领先 t</span><strong title={leadText}>{leadText}</strong></div>
        <div><span>执行状态</span><strong className={adaptive?.running || bridge?.armed ? "positive" : ""}>{adaptive?.running ? "运行中" : bridge?.armed ? "已解锁" : "暂停"}</strong></div>
        <div><span>会话 P/L</span><strong className={Number(adaptive?.session_pnl) >= 0 ? "positive" : ""}>{money(adaptive?.session_pnl)}</strong></div>
        <div><span>价格双源</span><strong className={adaptive?.price_stream?.connected ? "positive" : ""}>{adaptive?.price_stream?.connected ? `CL ${adaptive.price_stream.chainlink_assets}/4 · BN ${adaptive.price_stream.binance_assets}/4` : "价格重连中"}</strong></div>
      </div>
      <div className="command-controls">
        <label>每笔限额 <input inputMode="decimal" value={notional} disabled={adaptive?.running} onChange={(event) => setNotional(event.target.value)} /></label>
        <label>持续分钟 <input inputMode="numeric" value={duration} disabled={adaptive?.running} onChange={(event) => setDuration(event.target.value)} /></label>
        {!adaptive?.running ? <button className="primary-button" type="button" onClick={() => void command("start")} disabled={busy !== null || !adaptive?.live_eligible}>{busy === "start" ? <LoaderCircle className="spin" size={17} /> : <Play size={17} />}启动</button> : <button className="stop-button" type="button" onClick={() => void command("stop")} disabled={busy !== null}>{busy === "stop" ? <LoaderCircle className="spin" size={17} /> : <CirclePause size={17} />}停止</button>}
        <button className="outline-button" type="button" onClick={() => void command("scan")} disabled={busy !== null}>{busy === "scan" ? <LoaderCircle className="spin" size={16} /> : <Gauge size={16} />}扫描</button>
        <button className={proxyEnabled ? "outline-button proxy-toggle active" : "outline-button proxy-toggle"} type="button" onClick={() => void toggleProxy()} disabled={proxyBusy || !proxyConfigured} title={proxyTitle}>{proxyBusy ? <LoaderCircle className="spin" size={16} /> : null}代理 {proxyConfigured ? proxyEnabled ? "ON" : "OFF" : "未配"}</button>
      </div>
    </section>

    <section className="content-grid">
      <div className="main-panel">
        <div className="section-title"><div><span className="eyebrow">本轮观察</span><h2>实时特征</h2></div><span>最后扫描 {time(adaptive?.last_scan_at)}</span></div>
        <div className="market-grid">
          {markets.map(([asset, market]) => {
            const cardDuration = market.duration_seconds ?? marketDuration();
            const cardRemaining = market.end_at ? remainingTo(market.end_at, serverClock) : remainingNow(market.remaining, adaptive?.snapshot?.generated_at, serverClock);
            const cardProgress = clamp(((cardDuration - cardRemaining) / cardDuration) * 100);
            const yesAsk = validPrice(market.up?.ask);
            const noAsk = validPrice(market.down?.ask);
            const yesMid = midPrice(market.up);
            const noMid = midPrice(market.down);
            const yesProbability = yesMid ?? (noMid === null ? null : 1 - noMid);
            const yesPct = yesProbability === null ? 50 : clamp(yesProbability * 100, 1, 99);
            const modelUp = Number(market.model_up_probability ?? 0);
            const modelDown = Number(market.model_down_probability ?? 0);
            const predictedMove = market.predicted_move_open_bps ?? market.move_open_bps;
            const predictedMoveReady = hasNumericValue(predictedMove);
            const momentumValue = market.move_60s_bps ?? market.move_15s_bps;
            const momentumReady = momentumValue !== undefined && momentumValue !== "" && Number.isFinite(Number(momentumValue));
            const health = marketHealth(market, serverClock);
            return <article className={market.eligible ? "market-card eligible-card" : "market-card"} key={asset}>
              <div className="market-card-head">
                <strong>{asset.split("-")[0].toUpperCase()} <span className="mini-round" style={{ "--round-progress": `${cardProgress}%` } as CSSProperties} title={`${asset.split("-")[0].toUpperCase()} 剩余 ${cardRemaining}s`}>{compactRemaining(cardRemaining)}</span></strong>
                <div className="market-flags"><span className={`ws-state health-${health.className}`} title={health.title}>{health.text}</span><i className={market.eligible ? "signal-dot active" : "signal-dot"} /></div>
              </div>
              {market.status === "live" && market.up && market.down ? <>
                <div className="quote-hero">
                  <button type="button" className={yesAsk === null ? "stale-quote" : ""} disabled={yesAsk === null || manualBusy !== null} onClick={() => void manualBuy(asset, "UP", market.up)}>
                    <span>YES</span><strong>{manualBusy === `${asset}:UP` ? "..." : displayCents(market.up.ask)}</strong><small><b>bid {displayCents(market.up.bid)}</b></small>
                  </button>
                  <button type="button" className={noAsk === null ? "stale-quote" : ""} disabled={noAsk === null || manualBusy !== null} onClick={() => void manualBuy(asset, "DOWN", market.down)}>
                    <span>NO</span><strong>{manualBusy === `${asset}:DOWN` ? "..." : displayCents(market.down.ask)}</strong><small><b>bid {displayCents(market.down.bid)}</b></small>
                  </button>
                </div>
                <div className="probability-bars">
                  <div className="price-balance" style={{ "--yes-width": `${yesPct}%` } as CSSProperties} aria-label={`YES ${displayCents(market.up.ask)} NO ${displayCents(market.down.ask)}`}>
                    <div className="bar-labels"><span>盘口 YES</span><span>盘口 NO</span></div>
                    <i />
                    <div className="bar-values"><b>{Math.round(yesPct)}%</b><b>{Math.round(100 - yesPct)}%</b></div>
                  </div>
                  <div className="model-panel" style={{ "--model-up": `${clamp(modelUp * 100, 1, 99)}%` } as CSSProperties} aria-label={`UP ${pct(modelUp)} DOWN ${pct(modelDown)}`}>
                    <div className="bar-labels"><span>模型 UP</span><span>模型 DOWN</span></div>
                    <i />
                    <div className="bar-values"><b>{Math.round(modelUp * 100)}%</b><b>{Math.round(modelDown * 100)}%</b></div>
                  </div>
                </div>
                <div className="market-meta">
                  <div className={!predictedMoveReady ? "oracle" : Number(predictedMove) >= 0 ? "oracle up" : "oracle down"}><span>预测偏离</span><b>{signedBps(predictedMove, predictedMoveReady)}</b></div>
                  <div className={!momentumReady ? "oracle" : Number(momentumValue) >= 0 ? "oracle up" : "oracle down"}><span>60s 动量</span><b>{signedBps(momentumValue, momentumReady)}</b></div>
                </div>
              </> : <div className="market-unavailable">{market.reason === "market_unavailable" ? "合约切换中" : "行情暂不可用"}</div>}
            </article>;
          })}
          {!markets.length && <div className="empty">正在加载 BTC、ETH、SOL、XRP 的 5m 市场。</div>}
        </div>
        <div className="section-title orders-title"><div><span className="eyebrow">本轮 / 上一轮</span><h2>下单日志</h2></div><span>更新 {time(adaptive?.snapshot?.generated_at)}</span></div>
        <div className="table-wrap order-table-wrap"><table className="order-table"><thead><tr><th>市场</th><th>方向</th><th>点击/当前</th><th>限价</th><th>实际成交</th><th>订单状态</th></tr></thead><tbody>{orderSections.map((section, sectionIndex) => [
          sectionIndex > 0 ? <tr className="order-section-divider" key={`${section.key}-divider`}><td colSpan={6}><span />{section.title} · {time(section.started_at)}<span /></td></tr> : <tr className="order-section-heading" key={`${section.key}-heading`}><td colSpan={6}>{section.title} · {time(section.started_at)}</td></tr>,
          section.key === "previous" && section.summary ? <tr className="order-summary-row" key={`${section.key}-summary`}><td colSpan={6}><strong>{section.title}汇总收益</strong><span>信号 <b>{section.summary.signals}</b></span><span>胜/负 <b>{section.summary.wins}/{section.summary.losses}</b></span><span>待定 <b>{section.summary.pending}</b></span><em>{resultSourceText(section.summary.result_source)}</em><strong className={Number(section.summary.pnl) >= 0 ? "summary-pnl positive" : "summary-pnl negative"}>{money(section.summary.pnl)}</strong></td></tr> : null,
          ...section.orders.map((row, index) => {
          const direction = String(row.outcome).toUpperCase();
          const directionClass = direction === "UP" || direction === "YES" ? "direction-up" : direction === "DOWN" || direction === "NO" ? "direction-down" : "";
          const actual = row.actual_price ? `${displayCents(row.actual_price)}${row.filled_shares ? ` / ${compactShares(row.filled_shares)}` : ""}` : "-";
          const seenPrice = row.ui_price || row.book_price ? `${row.ui_price ? displayCents(row.ui_price) : "-"} / ${row.book_price ? displayCents(row.book_price) : "-"}` : "-";
          const pnl = settledPnl(row);
          const statusText = pnl === null ? row.status : money(pnl);
          const statusClass = pnl !== null ? `${pnl >= 0 ? "positive" : "negative"} order-status` : row.status.includes("已提交") || row.status.includes("已挂单") ? "positive order-status" : "order-status";
          return <tr key={`${section.key}-${row.updated_at}-${row.asset}-${row.outcome}-${index}`} className={`${row.decision.includes("手动") ? "manual-row" : ""} ${row.kind === "trigger" ? "trigger-row" : ""}`}><td>{row.asset}</td><td><span className={`direction-chip ${directionClass}`}>{row.outcome}</span></td><td>{seenPrice}</td><td>{displayCents(row.price)}</td><td className={row.actual_price ? "positive" : ""}>{actual}</td><td className={statusClass}>{statusText}</td></tr>;
        })
        ])}{!orderRowCount && <tr><td className="empty-cell" colSpan={6}>本轮暂无通过信号或下单。</td></tr>}</tbody></table></div>
        <div className="section-title pnl-title"><div><span className="eyebrow">真实账本</span><h2>过去 24 小时累计收益</h2></div><span>{realCurve?.trade_count ?? 0} 笔已结算真实单 · {time(realCurve?.ended_at)}</span></div>
        <section className="real-pnl-panel">
          <div className="real-pnl-stats">
            <div><span>24h 累计</span><strong className={Number(realCurve?.total_pnl) >= 0 ? "positive" : "negative"}>{money(realCurve?.total_pnl)}</strong></div>
            <div><span>胜 / 负</span><strong>{realCurve?.wins ?? 0} / {realCurve?.losses ?? 0}</strong></div>
            <div><span>真实单</span><strong>{realCurve?.trade_count ?? 0}</strong></div>
          </div>
          <div className="real-pnl-chart">
            <svg viewBox={`0 0 ${realPnlChart.width} ${realPnlChart.height}`} role="img" aria-label="过去24小时真实下单累计收益曲线" preserveAspectRatio="none">
              <line className="chart-zero" x1="22" x2={realPnlChart.width - 22} y1={realPnlChart.zeroY} y2={realPnlChart.zeroY} />
              {realPnlChart.area && <polygon className={Number(realCurve?.total_pnl) >= 0 ? "chart-area positive-area" : "chart-area negative-area"} points={realPnlChart.area} />}
              {realPnlChart.line && <polyline className={Number(realCurve?.total_pnl) >= 0 ? "chart-line positive-line" : "chart-line negative-line"} points={realPnlChart.line} />}
              {realPnlChart.last && <circle className={Number(realCurve?.total_pnl) >= 0 ? "chart-dot positive-dot" : "chart-dot negative-dot"} cx={realPnlChart.last.x} cy={realPnlChart.last.y} r="4" />}
            </svg>
            <div className="chart-scale"><span>{money(realPnlChart.max)}</span><span>{money(realPnlChart.min)}</span></div>
            {!realCurve?.trade_count && <div className="chart-empty">过去 24 小时还没有已结算真实单。</div>}
          </div>
        </section>
        <div className="section-title trades-title"><div><span className="eyebrow">模拟账本</span><h2>每轮模拟收益</h2></div><span>按下单日志同口径聚合</span></div>
        <div className="table-wrap"><table><thead><tr><th>轮次</th><th>信号</th><th>胜 / 负</th><th>成本</th><th>模拟 P/L</th><th>ROI</th></tr></thead><tbody>{simulationRounds.map((row) => {
          const isRealRound = Number(row.real_signals ?? 0) > 0 || row.trade_mode === "real" || row.trade_mode === "mixed";
          const pnlClass = isRealRound ? Number(row.pnl) >= 0 ? "positive" : "negative" : "neutral-pnl";
          const roiClass = isRealRound ? Number(row.roi) >= 0 ? "positive" : "negative" : "neutral-pnl";
          return <tr key={`${row.epoch}-${row.interval}`} className={isRealRound ? "real-round" : "paper-round"}><td>{time(row.started_at)} · {row.interval}</td><td>{row.signals}</td><td>{row.wins} / {row.losses}</td><td>{money(row.cost)}</td><td className={pnlClass}>{money(row.pnl)}</td><td className={roiClass}>{pct(row.roi)}</td></tr>;
        })}{!simulationRounds.length && <tr><td className="empty-cell" colSpan={6}>等待模拟信号官方结算。</td></tr>}</tbody></table></div>
      </div>
      <aside className="side-panel"><div className="section-title"><div><span className="eyebrow">审计日志</span><h2>决策轨迹</h2></div></div><div className="event-list">{events.map((event, index) => <div className="event" key={`${event.time}-${index}`}><time>{time(event.time)}</time><strong>{event.event.replaceAll("_", " ")}</strong><p>{event.detail}</p></div>)}{!events.length && <div className="empty">启动后将记录轮次、特征、拒绝原因、成交与结算。</div>}</div></aside>
    </section>
  </main>;
}
