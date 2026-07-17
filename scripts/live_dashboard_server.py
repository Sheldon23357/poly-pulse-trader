"""Local-only bridge between the dashboard and Polymarket's authenticated APIs.

Private keys never leave this process.  The browser talks to the dashboard
worker, which in turn can reach this server only while running locally.
"""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import threading
import time
import copy
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

import httpx
from dotenv import load_dotenv

from polymarket_trader.clients.auth import build_authenticated_clob_client
from polymarket_trader.crypto_tail import (
    CryptoMarket,
    EntryDecision,
    ReplicaBoxSettings,
    SideQuote,
    TailSettings,
    boxed_pair,
    confirmed_tail_entry,
    replica_boxed_pair,
)
from polymarket_trader.adaptive_15m import (
    DEXTER_STRATEGY,
    STRATEGY,
    TAIL_STRATEGY,
    DexterFeatures,
    MomentumFeatures,
    TailLotteryFeatures,
    dexter_edge,
    dexter_required_confidence,
    dexter_prediction,
    next_scan_delay,
    order_shares,
    scan_sleeve,
    should_enter,
    should_enter_dexter,
    should_enter_tail,
    target_probability,
)


ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=True)
PROXY_STATE_FILE = ROOT / ".runtime" / "network-proxy.json"
PROXY_ENV_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")


def _stored_proxy_enabled() -> bool:
    try:
        payload = json.loads(PROXY_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(payload, dict) and "enabled" in payload:
            return bool(payload["enabled"])
    except Exception:  # noqa: BLE001
        pass
    raw = os.getenv("DASHBOARD_PROXY_ENABLED")
    if raw is not None:
        return raw.strip().lower() not in {"0", "false", "no", "off"}
    return bool((os.getenv("DASHBOARD_PROXY_URL") or "").strip())


def _persist_proxy_enabled(enabled: bool) -> None:
    PROXY_STATE_FILE.parent.mkdir(exist_ok=True)
    PROXY_STATE_FILE.write_text(
        json.dumps({"enabled": enabled, "updated_at": datetime.now(timezone.utc).isoformat()}, ensure_ascii=False),
        encoding="utf-8",
    )


def configure_network_proxy(enabled: bool | None = None) -> str:
    enabled = _stored_proxy_enabled() if enabled is None else bool(enabled)
    proxy_url = (os.getenv("DASHBOARD_PROXY_URL") or "").strip()
    if not enabled or not proxy_url:
        for key in PROXY_ENV_KEYS:
            os.environ.pop(key, None)
        return ""
    for key in PROXY_ENV_KEYS:
        os.environ[key] = proxy_url
    no_proxy = os.getenv("NO_PROXY") or os.getenv("no_proxy") or "127.0.0.1,localhost,::1"
    os.environ["NO_PROXY"] = no_proxy
    os.environ["no_proxy"] = no_proxy
    return proxy_url


NETWORK_PROXY_URL = configure_network_proxy()


def network_proxy_status() -> dict[str, Any]:
    return {
        "enabled": bool(NETWORK_PROXY_URL),
        "configured_url": os.getenv("DASHBOARD_PROXY_URL") or "",
        "active_url": NETWORK_PROXY_URL,
        "no_proxy": os.getenv("NO_PROXY") or "",
    }


def set_network_proxy_enabled(enabled: bool) -> dict[str, Any]:
    global NETWORK_PROXY_URL, GAMMA_CLIENT, AUTH_CLIENT
    _persist_proxy_enabled(enabled)
    NETWORK_PROXY_URL = configure_network_proxy(enabled)
    if "GAMMA_CLIENT" in globals():
        try:
            GAMMA_CLIENT.close()
        except Exception:  # noqa: BLE001
            pass
        GAMMA_CLIENT = build_gamma_client()
    if "AUTH_CLIENT_LOCK" in globals() and "AUTH_CLIENT" in globals():
        with AUTH_CLIENT_LOCK:
            AUTH_CLIENT = None
    audit("network_proxy_changed", f"enabled={bool(NETWORK_PROXY_URL)} url={NETWORK_PROXY_URL or 'direct'}")
    return network_proxy_status()


def websocket_proxy_options() -> dict[str, Any]:
    proxy_url = (NETWORK_PROXY_URL or os.getenv("HTTPS_PROXY") or os.getenv("ALL_PROXY") or "").strip()
    if not proxy_url:
        return {}
    parsed = urlparse(proxy_url)
    if not parsed.hostname:
        return {}
    scheme = (parsed.scheme or "http").lower()
    proxy_type = "http"
    if scheme.startswith("socks5"):
        proxy_type = "socks5"
    elif scheme.startswith("socks4"):
        proxy_type = "socks4"
    options: dict[str, Any] = {
        "http_proxy_host": parsed.hostname,
        "http_proxy_port": parsed.port or (443 if scheme == "https" else 1080 if proxy_type.startswith("socks") else 80),
        "proxy_type": proxy_type,
    }
    if parsed.username:
        options["http_proxy_auth"] = (unquote(parsed.username), unquote(parsed.password or ""))
    return options

DATA_API = "https://data-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
GEO_API = "https://polymarket.com/api/geoblock"
BINANCE_API = "https://api.binance.com"
HOST = "127.0.0.1"
PORT = int(os.getenv("DASHBOARD_BRIDGE_PORT", "8790"))
MAX_ORDER_USDC = Decimal(os.getenv("DASHBOARD_MAX_ORDER_USDC", "20"))
MAX_SLIPPAGE = Decimal(os.getenv("DASHBOARD_MAX_SLIPPAGE", "0.05"))
AUDIT_LOG = ROOT / ".runtime" / "execution-bridge.log"
GAMMA_API = "https://gamma-api.polymarket.com"
GAMMA_FAST_TIMEOUT = httpx.Timeout(2.4, connect=0.9, read=2.0, write=0.5, pool=0.5)
GAMMA_BACKGROUND_TIMEOUT = httpx.Timeout(1.8, connect=0.6, read=1.3, write=0.5, pool=0.5)
GAMMA_HEADERS = {"accept": "application/json"}
CLOB_HEADERS = {
    "accept": "application/json",
    "origin": "https://polymarket.com",
    "referer": "https://polymarket.com/",
    "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
}


def build_gamma_client() -> httpx.Client:
    return httpx.Client(
        http2=False,
        headers=GAMMA_HEADERS,
        limits=httpx.Limits(max_connections=64, max_keepalive_connections=16, keepalive_expiry=8),
    )


GAMMA_CLIENT = build_gamma_client()


def gamma_get(url: str, *, timeout: httpx.Timeout | float, isolated: bool = False) -> httpx.Response:
    if isolated:
        return httpx.get(url, timeout=timeout, headers=GAMMA_HEADERS)
    try:
        return GAMMA_CLIENT.get(url, timeout=timeout)
    except httpx.PoolTimeout:
        return httpx.get(url, timeout=timeout, headers=GAMMA_HEADERS)


BOT_ASSETS = ("btc", "eth", "sol", "xrp")
REPLICA_INTERVALS = (("5m", 300), ("15m", 900))
BOT_DEFAULT_NOTIONAL = Decimal(os.getenv("DASHBOARD_BOT_PAPER_NOTIONAL_USDC", "2"))
BOT_MAX_NOTIONAL = Decimal(os.getenv("DASHBOARD_BOT_MAX_NOTIONAL_USDC", "2"))
COPY_TARGET_USERNAME = os.getenv("DASHBOARD_COPY_TARGET_USERNAME", "").strip()
COPY_TARGET_ADDRESS = os.getenv("DASHBOARD_COPY_TARGET_ADDRESS", "").strip()
COPY_POLL_SECONDS = max(1.0, float(os.getenv("DASHBOARD_COPY_POLL_SECONDS", "1")))
COPY_DEFAULT_NOTIONAL = Decimal(os.getenv("DASHBOARD_COPY_NOTIONAL_USDC", "5"))
COPY_MAX_NOTIONAL = min(MAX_ORDER_USDC, Decimal(os.getenv("DASHBOARD_COPY_MAX_NOTIONAL_USDC", "5")))
COPY_MAX_SLIPPAGE = Decimal(os.getenv("DASHBOARD_COPY_MAX_SLIPPAGE", "0.05"))
COPY_MIN_REMAINING_SECONDS = int(os.getenv("DASHBOARD_COPY_MIN_REMAINING_SECONDS", "15"))
COPY_MAX_EVENT_AGE_SECONDS = int(os.getenv("DASHBOARD_COPY_MAX_EVENT_AGE_SECONDS", "30"))
COPY_SLUG = re.compile(r"^(btc|eth|sol|xrp)-updown-(5m|15m)-(\d+)$")
ADAPTIVE_DB = ROOT / ".runtime" / "adaptive-15m.sqlite3"
ADAPTIVE_DEFAULT_NOTIONAL = Decimal(os.getenv("DASHBOARD_ADAPTIVE_NOTIONAL_USDC", "5"))
ADAPTIVE_MAX_NOTIONAL = min(MAX_ORDER_USDC, Decimal(os.getenv("DASHBOARD_ADAPTIVE_MAX_NOTIONAL_USDC", "20")))
ADAPTIVE_MAX_SESSION_LOSS = Decimal(os.getenv("DASHBOARD_ADAPTIVE_MAX_SESSION_LOSS_USDC", "4"))
ADAPTIVE_ASSETS = ("btc", "eth", "sol", "xrp")
ADAPTIVE_INTERVALS = {"5m": 300}
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("DASHBOARD_SQLITE_BUSY_TIMEOUT_MS", "30000"))
ADAPTIVE_MAX_AUTO_ORDERS_PER_ROUND = int(os.getenv("DASHBOARD_MAX_AUTO_ORDERS_PER_ROUND", "5"))
ADAPTIVE_MAX_AUTO_ORDERS_PER_ASSET = int(os.getenv("DASHBOARD_MAX_AUTO_ORDERS_PER_ASSET", "2"))
DEXTER_DYNAMIC_BASE_EDGE = Decimal(os.getenv("DASHBOARD_DEXTER_BASE_EDGE", "0.04"))
DEXTER_REPEAT_EDGE_STEP = Decimal(os.getenv("DASHBOARD_DEXTER_REPEAT_EDGE_STEP", "0.06"))
DEXTER_OPPOSITE_EDGE_STEP = Decimal(os.getenv("DASHBOARD_DEXTER_OPPOSITE_EDGE_STEP", "0.05"))
DEXTER_EVEN_PRICE_EDGE_ADD = Decimal(os.getenv("DASHBOARD_DEXTER_EVEN_PRICE_EDGE_ADD", "0.04"))
DEXTER_MID_PRICE_EDGE_ADD = Decimal(os.getenv("DASHBOARD_DEXTER_MID_PRICE_EDGE_ADD", "0.14"))
DEXTER_HIGH_PRICE_EDGE_ADD = Decimal(os.getenv("DASHBOARD_DEXTER_HIGH_PRICE_EDGE_ADD", "0.20"))
DEXTER_VERY_HIGH_PRICE_EDGE_ADD = Decimal(os.getenv("DASHBOARD_DEXTER_VERY_HIGH_PRICE_EDGE_ADD", "0.24"))
DEXTER_LOW_VALUE_MIN_PRICE = Decimal(os.getenv("DASHBOARD_DEXTER_LOW_VALUE_MIN_PRICE", "0.12"))
DEXTER_LOW_VALUE_MAX_PRICE = Decimal(os.getenv("DASHBOARD_DEXTER_LOW_VALUE_MAX_PRICE", "0.49"))
DEXTER_LOW_VALUE_MIN_EDGE = Decimal(os.getenv("DASHBOARD_DEXTER_LOW_VALUE_MIN_EDGE", "0.18"))
DEXTER_LOW_VALUE_MIN_CONFIDENCE = Decimal(os.getenv("DASHBOARD_DEXTER_LOW_VALUE_MIN_CONFIDENCE", "0.56"))
DEXTER_LOW_VALUE_MAX_SPREAD = Decimal(os.getenv("DASHBOARD_DEXTER_LOW_VALUE_MAX_SPREAD", "0.04"))
DEXTER_MOMENTUM_CONFLICT_MIN_EDGE = Decimal(os.getenv("DASHBOARD_DEXTER_MOMENTUM_CONFLICT_MIN_EDGE", "0.18"))
DEXTER_MOMENTUM_CONFLICT_MIN_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_MOMENTUM_CONFLICT_MIN_BPS", "0.5"))
DEXTER_LATE_REVERSAL_SECONDS = int(os.getenv("DASHBOARD_DEXTER_LATE_REVERSAL_SECONDS", "90"))
DEXTER_MOMENTUM_DISAGREE_MIN_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_MOMENTUM_DISAGREE_MIN_BPS", "0.5"))
DEXTER_HIGH_VOLATILITY_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_HIGH_VOLATILITY_BPS", "6"))
DEXTER_HIGH_VOLATILITY_MIN_EDGE = Decimal(os.getenv("DASHBOARD_DEXTER_HIGH_VOLATILITY_MIN_EDGE", "0.18"))
DEXTER_LATE_HIGH_PRICE_SECONDS = int(os.getenv("DASHBOARD_DEXTER_LATE_HIGH_PRICE_SECONDS", "120"))
DEXTER_LATE_HIGH_PRICE_MIN = Decimal(os.getenv("DASHBOARD_DEXTER_LATE_HIGH_PRICE_MIN", "0.70"))
DEXTER_LATE_HIGH_PRICE_MIN_EDGE = Decimal(os.getenv("DASHBOARD_DEXTER_LATE_HIGH_PRICE_MIN_EDGE", "0.16"))
DEXTER_LATE_LOW_PRICE_SECONDS = int(os.getenv("DASHBOARD_DEXTER_LATE_LOW_PRICE_SECONDS", "90"))
DEXTER_LATE_LOW_PRICE_MAX = Decimal(os.getenv("DASHBOARD_DEXTER_LATE_LOW_PRICE_MAX", "0.60"))
DEXTER_LATE_LOW_PRICE_MIN_DISTANCE_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_LATE_LOW_PRICE_MIN_DISTANCE_BPS", "6"))
DEXTER_FINAL_MID_PRICE_SECONDS = int(os.getenv("DASHBOARD_DEXTER_FINAL_MID_PRICE_SECONDS", "60"))
DEXTER_FINAL_MID_PRICE_MIN = Decimal(os.getenv("DASHBOARD_DEXTER_FINAL_MID_PRICE_MIN", "0.30"))
DEXTER_FINAL_MID_PRICE_MAX = Decimal(os.getenv("DASHBOARD_DEXTER_FINAL_MID_PRICE_MAX", "0.60"))
DEXTER_FINAL_MID_PRICE_MIN_DISTANCE_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_FINAL_MID_PRICE_MIN_DISTANCE_BPS", "8"))
DEXTER_MAX_SIGNALS_PER_ROUND_SIDE = int(os.getenv("DASHBOARD_DEXTER_MAX_SIGNALS_PER_ROUND_SIDE", "3"))
DEXTER_STABLE_TICKS_REQUIRED = int(os.getenv("DASHBOARD_DEXTER_STABLE_TICKS_REQUIRED", "3"))
DEXTER_STABLE_TICK_MAX_GAP_SECONDS = float(os.getenv("DASHBOARD_DEXTER_STABLE_TICK_MAX_GAP_SECONDS", "3"))
DEXTER_REPEAT_CONFIDENCE_STEP = Decimal(os.getenv("DASHBOARD_DEXTER_REPEAT_CONFIDENCE_STEP", "0.03"))
DEXTER_OPPOSITE_CONFIDENCE_STEP = Decimal(os.getenv("DASHBOARD_DEXTER_OPPOSITE_CONFIDENCE_STEP", "0.025"))
DEXTER_CONSENSUS_MID_MIN_PRICE = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_MIN_PRICE", "0.52"))
DEXTER_CONSENSUS_MID_MAX_PRICE = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_MAX_PRICE", "0.72"))
DEXTER_CONSENSUS_MID_MIN_CONFIDENCE = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_MIN_CONFIDENCE", "0.58"))
DEXTER_CONSENSUS_MID_MIN_DISTANCE_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_MIN_DISTANCE_BPS", "1.5"))
DEXTER_CONSENSUS_MID_EDGE_EARLY = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_EDGE_EARLY", "0.10"))
DEXTER_CONSENSUS_MID_EDGE_OPEN = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_EDGE_OPEN", "0.08"))
DEXTER_CONSENSUS_MID_EDGE_MID = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_EDGE_MID", "0.03"))
DEXTER_CONSENSUS_MID_EDGE_LATE = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_EDGE_LATE", "0.06"))
DEXTER_CONSENSUS_MID_EDGE_FINAL = Decimal(os.getenv("DASHBOARD_DEXTER_CONSENSUS_MID_EDGE_FINAL", "0.10"))
DEXTER_LAG_EV_MIN_15S_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_MIN_15S_BPS", "2.5"))
DEXTER_LAG_EV_MIN_60S_BPS = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_MIN_60S_BPS", "1.5"))
DEXTER_LAG_EV_BASE = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_BASE", "0.015"))
DEXTER_LAG_EV_PER_15S_BP = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_PER_15S_BP", "0.006"))
DEXTER_LAG_EV_PER_60S_BP = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_PER_60S_BP", "0.002"))
DEXTER_LAG_EV_MAX = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_MAX", "0.06"))
DEXTER_LAG_EV_MAX_PRICE = Decimal(os.getenv("DASHBOARD_DEXTER_LAG_EV_MAX_PRICE", "0.80"))
MARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
RTDS_WS = "wss://ws-live-data.polymarket.com"
BINANCE_STREAM_KIND = os.getenv("DASHBOARD_BINANCE_STREAM_KIND", "trade,bookTicker")
BINANCE_STREAM_KINDS = [kind.strip() for kind in BINANCE_STREAM_KIND.split(",") if kind.strip()]
BINANCE_WS = "wss://stream.binance.com:9443/stream?streams=" + "/".join(
    f"{asset}usdt@{kind}" for asset in ADAPTIVE_ASSETS for kind in BINANCE_STREAM_KINDS
)
PRICE_STREAM_STALE_SECONDS = float(os.getenv("DASHBOARD_PRICE_STREAM_STALE_SECONDS", "8"))
PRICE_HISTORY_MAXLEN = int(os.getenv("DASHBOARD_PRICE_HISTORY_MAXLEN", "72000"))
LEAD_SECONDS_BY_ASSET: dict[str, Decimal] = {
    "btc": Decimal(os.getenv("DASHBOARD_BTC_LEAD_SECONDS", "1.85")),
    "eth": Decimal(os.getenv("DASHBOARD_ETH_LEAD_SECONDS", "0.40")),
    "sol": Decimal(os.getenv("DASHBOARD_SOL_LEAD_SECONDS", "0.78")),
    "xrp": Decimal(os.getenv("DASHBOARD_XRP_LEAD_SECONDS", "1.05")),
}
LEAD_CALIBRATION_INTERVAL_SECONDS = int(os.getenv("DASHBOARD_LEAD_CALIBRATION_INTERVAL_SECONDS", "600"))
LEAD_CALIBRATION_FIRST_DELAY_SECONDS = int(os.getenv("DASHBOARD_LEAD_CALIBRATION_FIRST_DELAY_SECONDS", "90"))
LEAD_CALIBRATION_LOOKBACK_SECONDS = int(os.getenv("DASHBOARD_LEAD_CALIBRATION_LOOKBACK_SECONDS", "1800"))
LEAD_CALIBRATION_MIN_COVERAGE_SECONDS = int(os.getenv("DASHBOARD_LEAD_CALIBRATION_MIN_COVERAGE_SECONDS", "900"))
LEAD_CALIBRATION_MIN_PAIRS = int(os.getenv("DASHBOARD_LEAD_CALIBRATION_MIN_PAIRS", "24"))
LEAD_CALIBRATION_MAX_MAD_BPS = Decimal(os.getenv("DASHBOARD_LEAD_CALIBRATION_MAX_MAD_BPS", "8"))
LEAD_CALIBRATION_SCORE_TOLERANCE_BPS = Decimal(os.getenv("DASHBOARD_LEAD_CALIBRATION_SCORE_TOLERANCE_BPS", "0.25"))
LEAD_CALIBRATION_CANDIDATES = tuple(
    Decimal(value.strip())
    for value in os.getenv(
        "DASHBOARD_LEAD_CALIBRATION_CANDIDATES",
        "0.20,0.35,0.50,0.75,1.00,1.25,1.50,1.75,2.00,2.50,3.00,4.00,5.00",
    ).split(",")
    if value.strip()
)
LEAD_BASIS_WINDOW_SECONDS = float(os.getenv("DASHBOARD_LEAD_BASIS_WINDOW_SECONDS", "45"))
LEAD_BASIS_MAX_PAIR_GAP_SECONDS = float(os.getenv("DASHBOARD_LEAD_BASIS_MAX_PAIR_GAP_SECONDS", "1.2"))
LEAD_BASIS_MIN_PAIRS = int(os.getenv("DASHBOARD_LEAD_BASIS_MIN_PAIRS", "8"))
CLOB_BOOK_REFRESH_TIMEOUT_SECONDS = float(os.getenv("DASHBOARD_CLOB_BOOK_REFRESH_TIMEOUT_SECONDS", "0.7"))
CLOB_QUOTE_STALE_SECONDS = float(os.getenv("DASHBOARD_CLOB_QUOTE_STALE_SECONDS", "3"))
ADAPTIVE_NEXT_MARKET_PREFETCH_SECONDS = int(os.getenv("DASHBOARD_NEXT_MARKET_PREFETCH_SECONDS", "75"))
PROBABILITY_MODEL_MIN_SAMPLES = int(os.getenv("DASHBOARD_PROBABILITY_MODEL_MIN_SAMPLES", "8"))
PROBABILITY_MODEL_PRIOR_WEIGHT = Decimal(os.getenv("DASHBOARD_PROBABILITY_MODEL_PRIOR_WEIGHT", "80"))
PROBABILITY_MODEL_MAX_EMPIRICAL_WEIGHT = Decimal(os.getenv("DASHBOARD_PROBABILITY_MODEL_MAX_EMPIRICAL_WEIGHT", "0.75"))
ML_LABEL_BATCH_LIMIT = int(os.getenv("DASHBOARD_ML_LABEL_BATCH_LIMIT", "12"))
SETTLEMENT_RESOLVE_BATCH_LIMIT = int(os.getenv("DASHBOARD_SETTLEMENT_RESOLVE_BATCH_LIMIT", "8"))
STRATEGY_REVIEW_INTERVAL_SECONDS = int(os.getenv("DASHBOARD_STRATEGY_REVIEW_INTERVAL_SECONDS", "1800"))
ACCOUNT_SUMMARY_CACHE_SECONDS = 4
ACCOUNT_SUMMARY_TIMEZONE = ZoneInfo("Asia/Shanghai")
ACCOUNT_SUMMARY_LOCK = threading.RLock()
ACCOUNT_SUMMARY_CACHE: tuple[float, dict[str, Any]] | None = None
AUTH_CLIENT_LOCK = threading.RLock()
AUTH_CLIENT: Any | None = None
GEOBLOCK_LOCK = threading.RLock()
GEOBLOCK_CHECKED_AT = 0.0
AUTO_REDEEM_INTERVAL_SECONDS = int(os.getenv("DASHBOARD_AUTO_REDEEM_INTERVAL_SECONDS", "600"))
AUTO_REDEEM_ARMED = (
    os.getenv("DASHBOARD_AUTO_REDEEM") == "YES_I_UNDERSTAND"
    or os.getenv("SETTLEMENT_AUTO_REDEEM") == "YES_I_UNDERSTAND"
)


def number(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return Decimal("0")


def decimal_text(value: Decimal) -> str:
    return format(value.normalize(), "f")


def marketable_buy_price(best_ask: Decimal) -> Decimal:
    """Use a marketable GTC limit from the current cached ask without another book read."""
    raw = min(Decimal("0.99"), best_ask + MAX_SLIPPAGE)
    tick = Decimal("0.01")
    return max(tick, (raw / tick).to_integral_value(rounding=ROUND_DOWN) * tick)


def passive_buy_price(best_bid: Decimal, best_ask: Decimal, tick: Decimal = Decimal("0.01")) -> Decimal:
    """Rest a buy order on the book without crossing the current ask."""
    if tick <= 0:
        tick = Decimal("0.01")
    if best_ask <= 0:
        return tick
    ask_cap = max(tick, best_ask - tick)
    if best_bid > 0:
        raw = min(best_bid + tick, ask_cap)
    else:
        raw = ask_cap
    return max(tick, min(Decimal("0.99"), (raw / tick).to_integral_value(rounding=ROUND_DOWN) * tick))


class MarketWebSocket:
    """Book-only CLOB top-of-book cache for the active four-market universe."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._tokens: dict[str, tuple[str, str]] = {}
        self._quotes: dict[str, dict[str, Decimal]] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._connected = False
        self._last_message_at: float | None = None
        self._last_book_poll_at: float | None = None
        self._last_error = ""
        self._refresh_lock = threading.Lock()

    def subscribe(self, tokens: dict[str, tuple[str, str]]) -> None:
        with self._lock:
            if tokens == self._tokens and self._thread is not None and self._thread.is_alive():
                return
            if tokens != self._tokens:
                self._tokens = tokens
                self._quotes = {token: quote for token, quote in self._quotes.items() if token in tokens}
                self._stop.set()
                self._stop = threading.Event()
                self._connected = False
                self._last_message_at = None
                self._last_error = ""
            if not self._tokens:
                return
            stop = self._stop
            token_snapshot = dict(self._tokens)
            self._thread = threading.Thread(target=self._loop, args=(stop, token_snapshot), name="polymarket-market-ws", daemon=True)
            self._thread.start()

    def restart(self) -> None:
        with self._lock:
            tokens = dict(self._tokens)
            self._stop.set()
            self._stop = threading.Event()
            self._connected = False
            self._last_message_at = None
            self._last_error = "network_proxy_changed"
            if not tokens:
                return
            stop = self._stop
            self._thread = threading.Thread(target=self._loop, args=(stop, tokens), name="polymarket-market-ws", daemon=True)
            self._thread.start()

    def _loop(self, stop: threading.Event, tokens: dict[str, tuple[str, str]]) -> None:
        import websocket

        while not stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(MARKET_WS, timeout=8, **websocket_proxy_options())
                ws.settimeout(1)
                ws.send(json.dumps({"assets_ids": list(tokens), "type": "market", "custom_feature_enabled": True}))
                with self._lock:
                    self._connected = True
                    self._last_error = ""
                last_ping = time.monotonic()
                while not stop.is_set():
                    if time.monotonic() - last_ping > 10:
                        ws.send("PING")
                        last_ping = time.monotonic()
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if raw is None:
                        raise websocket.WebSocketConnectionClosedException("market stream closed")
                    try:
                        messages = json.loads(raw)
                    except (TypeError, json.JSONDecodeError):
                        continue
                    for message in messages if isinstance(messages, list) else [messages]:
                        if not isinstance(message, dict):
                            continue
                        token = str(message.get("asset_id") or "")
                        if token not in tokens:
                            continue
                        bid = number(message.get("best_bid"))
                        ask = number(message.get("best_ask"))
                        ask_depth = Decimal("0")
                        if message.get("event_type") == "book":
                            bid = best_price(message.get("bids"), "bid") or bid
                            ask = best_price(message.get("asks"), "ask") or ask
                            ask_level = best_level(message.get("asks"), "ask")
                            ask_depth = number(ask_level.get("size")) if ask_level else Decimal("0")
                        if bid > 0 or ask > 0:
                            with self._lock:
                                previous = self._quotes.get(token, {})
                                self._quotes[token] = {
                                    "bid": bid if Decimal("0") < bid <= Decimal("1") else previous.get("bid", Decimal("0")),
                                    "ask": ask if Decimal("0") < ask <= Decimal("1") else previous.get("ask", Decimal("0")),
                                    "ask_depth": ask_depth if ask_depth > 0 else previous.get("ask_depth", Decimal("0")),
                                    "updated": Decimal(str(time.time())),
                                    "source": "websocket",
                                }
                                self._last_message_at = time.time()
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._last_error = type(exc).__name__
            finally:
                with self._lock:
                    self._connected = False
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:  # noqa: BLE001
                        pass
            if not stop.is_set():
                stop.wait(1)

    def refresh_books(self) -> None:
        if not self._refresh_lock.acquire(blocking=False):
            return
        try:
            self._refresh_books_locked()
        finally:
            self._refresh_lock.release()

    def _refresh_books_locked(self) -> None:
        with self._lock:
            tokens = dict(self._tokens)
        if not tokens:
            return

        def fetch(token: str) -> tuple[str, Decimal, Decimal, Decimal, str] | None:
            bid = Decimal("0")
            ask = Decimal("0")
            ask_depth = Decimal("0")
            source = "fast_book"
            try:
                book = book_for(token, timeout=CLOB_BOOK_REFRESH_TIMEOUT_SECONDS)
                bid = best_price(book.get("bids"), "bid") or Decimal("0")
                ask = best_price(book.get("asks"), "ask") or Decimal("0")
                ask_level = best_level(book.get("asks"), "ask")
                ask_depth = number(ask_level.get("size")) if ask_level else Decimal("0")
            except Exception:  # noqa: BLE001
                source = "price_api"
            if bid <= 0 or ask <= 0:
                try:
                    bid = bid if bid > 0 else price_for(token, "BUY", timeout=min(CLOB_BOOK_REFRESH_TIMEOUT_SECONDS, 0.7))
                    ask = ask if ask > 0 else price_for(token, "SELL", timeout=min(CLOB_BOOK_REFRESH_TIMEOUT_SECONDS, 0.7))
                    source = "price_api"
                except Exception:  # noqa: BLE001
                    pass
            if bid > 0 and ask > 0 and bid >= ask and source == "price_api":
                bid = Decimal("0")
            if bid <= 0 and ask <= 0:
                return None
            return token, bid, ask, ask_depth, source

        now = time.time()
        with ThreadPoolExecutor(max_workers=min(8, len(tokens))) as pool:
            for item in pool.map(fetch, tokens):
                if item is None:
                    continue
                token, bid, ask, ask_depth, source = item
                if bid <= 0 and ask <= 0:
                    continue
                with self._lock:
                    previous = self._quotes.get(token, {})
                    self._quotes[token] = {
                        "bid": bid if Decimal("0") < bid <= Decimal("1") else previous.get("bid", Decimal("0")),
                        "ask": ask if Decimal("0") < ask <= Decimal("1") else previous.get("ask", Decimal("0")),
                        "ask_depth": ask_depth if ask_depth > 0 else previous.get("ask_depth", Decimal("0")),
                        "updated": Decimal(str(now)),
                        "source": source,
                    }
                    self._last_book_poll_at = now

    def quote(self, token_id: str) -> dict[str, Any] | None:
        with self._lock:
            quote = self._quotes.get(token_id)
            if quote is None or time.time() - float(quote["updated"]) > CLOB_QUOTE_STALE_SECONDS:
                return None
            return quote.copy()

    def fresh_quote(self, token_id: str, max_age: float = 1.2) -> dict[str, Any] | None:
        with self._lock:
            quote = self._quotes.get(token_id)
            if quote is None or time.time() - float(quote["updated"]) > max_age:
                return None
            return quote.copy()

    def status(self) -> dict[str, Any]:
        with self._lock:
            newest_quote_at = max((float(quote.get("updated", 0)) for quote in self._quotes.values()), default=0.0)
            return {
                "connected": self._connected,
                "quote_count": len(self._quotes),
                "last_message_at": datetime.fromtimestamp(self._last_message_at, timezone.utc).isoformat() if self._last_message_at else None,
                "last_book_poll_at": datetime.fromtimestamp(self._last_book_poll_at, timezone.utc).isoformat() if self._last_book_poll_at else None,
                "newest_quote_age_seconds": round(max(0.0, time.time() - newest_quote_at), 3) if newest_quote_at else None,
                "quote_stale_seconds": CLOB_QUOTE_STALE_SECONDS,
                "book_timeout_seconds": CLOB_BOOK_REFRESH_TIMEOUT_SECONDS,
                "last_error": self._last_error or None,
            }


class CryptoPriceStream:
    """Polymarket RTDS feed for Chainlink reference prices and Binance momentum."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._history: dict[str, dict[str, deque[tuple[float, Decimal]]]] = {
            source: {asset: deque(maxlen=PRICE_HISTORY_MAXLEN) for asset in ADAPTIVE_ASSETS}
            for source in ("chainlink", "binance")
        }
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._binance_thread: threading.Thread | None = None
        self._connected = False
        self._binance_connected = False
        self._last_message_at: float | None = None
        self._source_last_message_at: dict[str, float] = {}
        self._last_error = ""
        self._binance_last_error = ""
        self._seed_lock = threading.RLock()
        self._binance_seed_attempts: dict[tuple[str, int], float] = {}
        self._binance_recent_seed_attempts: dict[str, float] = {}

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="crypto-rtds-ws", daemon=True)
            self._thread.start()
            self._binance_thread = threading.Thread(target=self._binance_loop, name="binance-direct-ws", daemon=True)
            self._binance_thread.start()

    def restart(self) -> None:
        with self._lock:
            self._stop.set()
            self._stop = threading.Event()
            self._connected = False
            self._binance_connected = False
            self._last_error = "network_proxy_changed"
            self._binance_last_error = "network_proxy_changed"
            self._thread = None
            self._binance_thread = None
        self.start()

    def _record(self, source: str, symbol: str, timestamp: Any, value: Any) -> None:
        if source == "chainlink":
            asset = symbol.casefold().split("/", 1)[0]
        else:
            asset = symbol.casefold().removesuffix("usdt")
        price = number(value)
        stamp = float(number(timestamp)) / 1000
        if asset not in ADAPTIVE_ASSETS or price <= 0 or stamp <= 0:
            return
        with self._lock:
            history = self._history[source][asset]
            if not history or stamp > history[-1][0]:
                history.append((stamp, price))
            elif stamp == history[-1][0]:
                history[-1] = (stamp, price)
            self._last_message_at = time.time()
            self._source_last_message_at[source] = time.time()
            if source == "binance":
                self._binance_last_error = ""
            elif source == "chainlink":
                self._last_error = ""

    def seed_history(self, source: str, points_by_asset: dict[str, list[tuple[float, Decimal]]]) -> int:
        if source not in self._history:
            return 0
        restored = 0
        with self._lock:
            for asset, points in points_by_asset.items():
                asset_key = asset.casefold()
                if asset_key not in ADAPTIVE_ASSETS:
                    continue
                history = list(self._history[source][asset_key])
                seen = {round(stamp, 3) for stamp, _price in history}
                for stamp, price in points:
                    if stamp <= 0 or price <= 0:
                        continue
                    rounded = round(stamp, 3)
                    if rounded in seen:
                        continue
                    history.append((stamp, price))
                    seen.add(rounded)
                    restored += 1
                self._history[source][asset_key] = deque(sorted(history, key=lambda item: item[0]), maxlen=PRICE_HISTORY_MAXLEN)
        return restored

    def _last_message_age(self) -> float | None:
        with self._lock:
            if self._last_message_at is None:
                return None
            return max(0.0, time.time() - self._last_message_at)

    def _loop(self) -> None:
        import websocket

        # RTDS currently streams both topics reliably when subscribed without
        # per-symbol filters; unsupported symbols are discarded in _record.
        subscriptions = [
            {"topic": "crypto_prices", "type": "update"},
            {"topic": "crypto_prices_chainlink", "type": "*", "filters": ""},
        ]
        while not self._stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(RTDS_WS, timeout=8, **websocket_proxy_options())
                ws.settimeout(1)
                ws.send(json.dumps({"action": "subscribe", "subscriptions": subscriptions}))
                with self._lock:
                    self._connected = True
                    self._last_error = ""
                last_ping = time.monotonic()
                last_rx = time.monotonic()
                while not self._stop.is_set():
                    if time.monotonic() - last_rx > PRICE_STREAM_STALE_SECONDS:
                        raise TimeoutError(f"RTDS stale > {PRICE_STREAM_STALE_SECONDS:.0f}s")
                    if time.monotonic() - last_ping >= 5:
                        ws.send("PING")
                        last_ping = time.monotonic()
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        continue
                    last_rx = time.monotonic()
                    try:
                        message = json.loads(raw)
                    except (TypeError, json.JSONDecodeError):
                        continue
                    if not isinstance(message, dict):
                        continue
                    topic = str(message.get("topic") or "")
                    payload = message.get("payload")
                    if not isinstance(payload, dict):
                        continue
                    source = "chainlink" if topic == "crypto_prices_chainlink" else "binance" if topic == "crypto_prices" else ""
                    if not source:
                        continue
                    self._record(source, str(payload.get("symbol") or ""), payload.get("timestamp"), payload.get("value"))
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._last_error = type(exc).__name__
            finally:
                with self._lock:
                    self._connected = False
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:  # noqa: BLE001
                        pass
            if not self._stop.is_set():
                self._stop.wait(1)

    def _binance_loop(self) -> None:
        import websocket

        while not self._stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(BINANCE_WS, timeout=8, **websocket_proxy_options())
                ws.settimeout(1)
                with self._lock:
                    self._binance_connected = True
                    self._binance_last_error = ""
                last_rx = time.monotonic()
                while not self._stop.is_set():
                    if time.monotonic() - last_rx > PRICE_STREAM_STALE_SECONDS:
                        raise TimeoutError(f"Binance stale > {PRICE_STREAM_STALE_SECONDS:.0f}s")
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        continue
                    last_rx = time.monotonic()
                    try:
                        message = json.loads(raw)
                    except (TypeError, json.JSONDecodeError):
                        continue
                    payload = message.get("data") if isinstance(message, dict) else None
                    if not isinstance(payload, dict):
                        continue
                    price = payload.get("c") or payload.get("p")
                    if price is None and payload.get("a") is not None and payload.get("b") is not None:
                        ask = number(payload.get("a"))
                        bid = number(payload.get("b"))
                        price = (ask + bid) / Decimal("2") if ask > 0 and bid > 0 else None
                    self._record("binance", str(payload.get("s") or ""), payload.get("E") or payload.get("T") or int(time.time() * 1000), price)
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._binance_last_error = type(exc).__name__
            finally:
                with self._lock:
                    self._binance_connected = False
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:  # noqa: BLE001
                        pass
            if not self._stop.is_set():
                self._stop.wait(1)

    def seed_binance_epoch(self, asset: str, epoch: int) -> None:
        key = (asset, epoch)
        now = time.time()
        with self._seed_lock:
            last_attempt = self._binance_seed_attempts.get(key, 0)
            if now - last_attempt < 15:
                return
            self._binance_seed_attempts[key] = now
            self._binance_seed_attempts = {
                cached_key: cached_at for cached_key, cached_at in self._binance_seed_attempts.items()
                if cached_key[1] >= epoch - 900
            }
        symbol = f"{asset.upper()}USDT"
        try:
            response = httpx.get(
                f"{BINANCE_API}/api/v3/klines",
                params={"symbol": symbol, "interval": "5m", "startTime": str(epoch * 1000), "limit": "1"},
                timeout=1.5,
            )
            response.raise_for_status()
            payload = response.json()
            row = payload[0] if isinstance(payload, list) and payload else None
            if not isinstance(row, list) or len(row) < 2:
                return
            open_time = float(number(row[0])) / 1000
            open_price = number(row[1])
            if open_price <= 0:
                return
            with self._lock:
                history = self._history["binance"][asset]
                if not any(abs(stamp - epoch) < 0.001 for stamp, _price in history):
                    history.append((open_time, open_price))
                    history = deque(sorted(history, key=lambda item: item[0]), maxlen=3600)
                    self._history["binance"][asset] = history
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                binance_at = self._source_last_message_at.get("binance", 0)
                if time.time() - binance_at > PRICE_STREAM_STALE_SECONDS:
                    self._binance_last_error = type(exc).__name__

    def seed_binance_recent(self, asset: str) -> None:
        now = time.time()
        with self._seed_lock:
            last_attempt = self._binance_recent_seed_attempts.get(asset, 0)
            if now - last_attempt < 5:
                return
            self._binance_recent_seed_attempts[asset] = now
        symbol = f"{asset.upper()}USDT"
        try:
            now_ts = time.time()
            ticker_response = httpx.get(
                f"{BINANCE_API}/api/v3/ticker/price",
                params={"symbol": symbol},
                timeout=0.9,
            )
            ticker_response.raise_for_status()
            ticker_payload = ticker_response.json()
            ticker_price = number(ticker_payload.get("price")) if isinstance(ticker_payload, dict) else Decimal("0")
            if ticker_price > 0:
                with self._lock:
                    history = list(self._history["binance"][asset])
                    history.append((now_ts, ticker_price))
                    self._history["binance"][asset] = deque(sorted(history, key=lambda item: item[0]), maxlen=3600)
                    self._last_message_at = time.time()
                    self._source_last_message_at["binance"] = time.time()
                    self._binance_last_error = ""
            response = httpx.get(
                f"{BINANCE_API}/api/v3/klines",
                params={"symbol": symbol, "interval": "1m", "limit": "8"},
                timeout=1.2,
            )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, list):
                return
            points: list[tuple[float, Decimal]] = []
            for row in payload:
                if not isinstance(row, list) or len(row) < 7:
                    continue
                open_time = float(number(row[0])) / 1000
                close_time = float(number(row[6])) / 1000
                open_price = number(row[1])
                close_price = number(row[4])
                if open_price > 0:
                    points.append((open_time, open_price))
                if close_price > 0:
                    points.append((min(close_time, now_ts), close_price))
            if not points:
                return
            with self._lock:
                history = list(self._history["binance"][asset])
                seen = {round(stamp, 3) for stamp, _price in history}
                for stamp, price in points:
                    rounded = round(stamp, 3)
                    if rounded not in seen:
                        history.append((stamp, price))
                        seen.add(rounded)
                self._history["binance"][asset] = deque(sorted(history, key=lambda item: item[0]), maxlen=3600)
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                binance_at = self._source_last_message_at.get("binance", 0)
                if time.time() - binance_at > PRICE_STREAM_STALE_SECONDS:
                    self._binance_last_error = type(exc).__name__

    def latest(self, source: str, asset: str, max_age: float) -> tuple[float, Decimal] | None:
        with self._lock:
            history = self._history[source][asset]
            if not history or time.time() - history[-1][0] > max_age:
                return None
            return history[-1]

    def at_or_before(self, source: str, asset: str, target: float, max_gap: float) -> tuple[float, Decimal] | None:
        with self._lock:
            for stamp, price in reversed(self._history[source][asset]):
                if stamp <= target:
                    return (stamp, price) if target - stamp <= max_gap else None
        return None

    def first_at_or_after(self, source: str, asset: str, target: float, max_lag: float) -> tuple[float, Decimal] | None:
        with self._lock:
            for stamp, price in self._history[source][asset]:
                if stamp >= target:
                    return (stamp, price) if stamp - target <= max_lag else None
        return None

    @staticmethod
    def _median_decimal(values: list[Decimal]) -> Decimal:
        ordered = sorted(values)
        midpoint = len(ordered) // 2
        if len(ordered) % 2:
            return ordered[midpoint]
        return (ordered[midpoint - 1] + ordered[midpoint]) / Decimal("2")

    @staticmethod
    def _percentile_decimal(values: list[Decimal], percentile: Decimal) -> Decimal:
        ordered = sorted(values)
        if not ordered:
            return Decimal("0")
        index = int((Decimal(len(ordered) - 1) * percentile).to_integral_value(rounding=ROUND_DOWN))
        return ordered[max(0, min(len(ordered) - 1, index))]

    @staticmethod
    def _at_or_before_from_history(
        history: list[tuple[float, Decimal]],
        target: float,
        max_gap: float,
    ) -> tuple[float, Decimal] | None:
        for stamp, price in reversed(history):
            if stamp <= target:
                return (stamp, price) if target - stamp <= max_gap else None
        return None

    def calibrate_lead_seconds(
        self,
        asset: str,
        *,
        candidates: tuple[Decimal, ...],
        prior_lead_seconds: Decimal,
        lookback_seconds: int,
        max_pair_gap: float,
        min_pairs: int,
    ) -> dict[str, Any] | None:
        now = time.time()
        cutoff = now - lookback_seconds
        with self._lock:
            chainlink_history = [
                (stamp, price) for stamp, price in self._history["chainlink"][asset]
                if stamp >= cutoff and price > 0
            ]
            binance_history = [
                (stamp, price) for stamp, price in self._history["binance"][asset]
                if stamp >= cutoff - max(float(max(candidates, default=Decimal("0"))), max_pair_gap) - 2 and price > 0
            ]
        if len(chainlink_history) < min_pairs or not binance_history:
            return None
        coverage_seconds = max(0.0, chainlink_history[-1][0] - chainlink_history[0][0])
        candidate_rows: list[dict[str, Any]] = []
        for lead_seconds in candidates:
            basis_values: list[Decimal] = []
            gaps: list[Decimal] = []
            lead = float(lead_seconds)
            for chainlink_at, chainlink_price in chainlink_history:
                paired = self._at_or_before_from_history(binance_history, chainlink_at - lead, max_pair_gap)
                if paired is None or paired[1] <= 0:
                    continue
                basis = (paired[1] / chainlink_price - Decimal("1")) * Decimal("10000")
                if abs(basis) > Decimal("150"):
                    continue
                basis_values.append(basis)
                gaps.append(Decimal(str((chainlink_at - lead) - paired[0])))
            if len(basis_values) < min_pairs:
                continue
            median_basis = self._median_decimal(basis_values)
            abs_residuals = [abs(value - median_basis) for value in basis_values]
            mad = self._median_decimal(abs_residuals)
            p90_abs = self._percentile_decimal(abs_residuals, Decimal("0.90"))
            avg_gap = sum(gaps, Decimal("0")) / Decimal(len(gaps)) if gaps else Decimal("0")
            pair_penalty = Decimal(min_pairs) / Decimal(len(basis_values)) if len(basis_values) else Decimal("10")
            score = mad + (p90_abs * Decimal("0.20")) + (pair_penalty * Decimal("0.10"))
            candidate_rows.append({
                "lead_seconds": lead_seconds,
                "basis_bps": median_basis,
                "basis_mad_bps": mad,
                "basis_p90_abs_bps": p90_abs,
                "sample_count": len(basis_values),
                "avg_pair_gap_seconds": avg_gap,
                "score": score,
            })
        if not candidate_rows:
            return None
        best_score = min(number(row["score"]) for row in candidate_rows)
        tolerance = max(LEAD_CALIBRATION_SCORE_TOLERANCE_BPS, best_score * Decimal("0.15"))
        near_best = [row for row in candidate_rows if number(row["score"]) <= best_score + tolerance]
        best = min(
            near_best,
            key=lambda row: (
                abs(number(row["lead_seconds"]) - prior_lead_seconds),
                number(row["score"]),
                -int(row["sample_count"]),
            ),
        )
        return {
            **best,
            "asset": asset,
            "lookback_seconds": lookback_seconds,
            "coverage_seconds": coverage_seconds,
            "candidates": candidate_rows,
        }

    def lead_adjusted_chainlink_prediction(
        self,
        asset: str,
        *,
        lead_seconds: Decimal,
        window_seconds: float,
        max_pair_gap: float,
        min_pairs: int,
    ) -> dict[str, Any] | None:
        """Predict the Chainlink price lead_seconds ahead from Binance after removing rolling basis."""
        lead = float(lead_seconds)
        with self._lock:
            chainlink_history = list(self._history["chainlink"][asset])
            binance_history = list(self._history["binance"][asset])
        if not chainlink_history or not binance_history:
            return None
        binance_now_at, binance_now = binance_history[-1]
        chainlink_now_at, chainlink_now = chainlink_history[-1]
        if time.time() - binance_now_at > max(PRICE_STREAM_STALE_SECONDS, 6):
            return None
        basis_values: list[Decimal] = []
        cutoff = chainlink_now_at - window_seconds
        for chainlink_at, chainlink_price in chainlink_history:
            if chainlink_at < cutoff or chainlink_price <= 0:
                continue
            target_binance_at = chainlink_at - lead
            paired: tuple[float, Decimal] | None = None
            for stamp, price in reversed(binance_history):
                if stamp <= target_binance_at:
                    if target_binance_at - stamp <= max_pair_gap:
                        paired = (stamp, price)
                    break
            if paired is None or paired[1] <= 0:
                continue
            basis_bps = (paired[1] / chainlink_price - Decimal("1")) * Decimal("10000")
            if abs(basis_bps) <= Decimal("100"):
                basis_values.append(basis_bps)
        basis_source = "lead_aligned"
        if len(basis_values) < min_pairs and chainlink_now > 0:
            basis_values = [(binance_now / chainlink_now - Decimal("1")) * Decimal("10000")]
            basis_source = "current_fallback"
        if not basis_values:
            return None
        ordered = sorted(basis_values)
        midpoint = len(ordered) // 2
        if len(ordered) % 2:
            basis_bps = ordered[midpoint]
        else:
            basis_bps = (ordered[midpoint - 1] + ordered[midpoint]) / Decimal("2")
        denominator = Decimal("1") + (basis_bps / Decimal("10000"))
        if denominator <= 0:
            return None
        predicted = binance_now / denominator
        return {
            "price": predicted,
            "basis_bps": basis_bps,
            "lead_seconds": lead_seconds,
            "pairs": len(basis_values),
            "source": basis_source,
            "binance_at": binance_now_at,
            "chainlink_at": chainlink_now_at,
        }

    def status(self) -> dict[str, Any]:
        with self._lock:
            age = max(0.0, time.time() - self._last_message_at) if self._last_message_at else None
            binance_at = self._source_last_message_at.get("binance")
            chainlink_at = self._source_last_message_at.get("chainlink")
            binance_age = max(0.0, time.time() - binance_at) if binance_at else None
            chainlink_age = max(0.0, time.time() - chainlink_at) if chainlink_at else None
            fresh = binance_age is not None and binance_age <= PRICE_STREAM_STALE_SECONDS
            last_error = self._binance_last_error or (self._last_error if not fresh else "")
            return {
                "connected": self._binance_connected and fresh,
                "socket_connected": self._connected or self._binance_connected,
                "rtds_connected": self._connected,
                "binance_direct_connected": self._binance_connected,
                "stale": not fresh,
                "last_message_age_seconds": round(age, 3) if age is not None else None,
                "binance_message_age_seconds": round(binance_age, 3) if binance_age is not None else None,
                "chainlink_message_age_seconds": round(chainlink_age, 3) if chainlink_age is not None else None,
                "last_message_at": datetime.fromtimestamp(self._last_message_at, timezone.utc).isoformat() if self._last_message_at else None,
                "last_error": last_error or None,
                "binance_last_error": self._binance_last_error or None,
                "rtds_last_error": self._last_error or None,
                "binance_stream": BINANCE_STREAM_KIND,
                "chainlink_assets": sum(bool(self._history["chainlink"][asset]) for asset in ADAPTIVE_ASSETS),
                "binance_assets": sum(bool(self._history["binance"][asset]) for asset in ADAPTIVE_ASSETS),
            }

    def price_series(self, asset: str, seconds: int = 1800, max_points: int = 720) -> dict[str, Any]:
        asset_key = str(asset or "").lower()
        if asset_key not in ADAPTIVE_ASSETS:
            raise ValueError("不支持的币种")
        seconds = max(60, min(21600, int(seconds or 1800)))
        max_points = max(60, min(2400, int(max_points or 720)))
        cutoff = time.time() - seconds

        def compact(points: list[tuple[float, Decimal]]) -> list[dict[str, Any]]:
            filtered = [(stamp, price) for stamp, price in points if stamp >= cutoff and price > 0]
            deduped: list[tuple[float, Decimal]] = []
            last_price: Decimal | None = None
            last_stamp = 0.0
            for stamp, price in filtered:
                if last_price is None or price != last_price or stamp - last_stamp >= 1:
                    deduped.append((stamp, price))
                    last_price = price
                    last_stamp = stamp
            if filtered and (not deduped or deduped[-1][0] != filtered[-1][0]):
                deduped.append(filtered[-1])
            filtered = deduped
            if len(filtered) > max_points:
                step = max(1, math.ceil(len(filtered) / max_points))
                filtered = filtered[::step]
                latest = deduped[-1] if deduped else None
                if latest and filtered[-1][0] != latest[0]:
                    filtered.append(latest)
            return [
                {
                    "time": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                    "stamp": round(stamp, 3),
                    "price": decimal_text(price),
                }
                for stamp, price in filtered
            ]

        with self._lock:
            chainlink_points = list(self._history["chainlink"][asset_key])
            binance_points = list(self._history["binance"][asset_key])
            chainlink_at = chainlink_points[-1][0] if chainlink_points else None
            binance_at = binance_points[-1][0] if binance_points else None
            return {
                "asset": asset_key,
                "seconds": seconds,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "status": self.status(),
                "latest": {
                    "chainlink": {
                        "price": decimal_text(chainlink_points[-1][1]) if chainlink_points else "",
                        "time": datetime.fromtimestamp(chainlink_at, timezone.utc).isoformat() if chainlink_at else None,
                        "age_seconds": round(max(0.0, time.time() - chainlink_at), 3) if chainlink_at else None,
                    },
                    "binance": {
                        "price": decimal_text(binance_points[-1][1]) if binance_points else "",
                        "time": datetime.fromtimestamp(binance_at, timezone.utc).isoformat() if binance_at else None,
                        "age_seconds": round(max(0.0, time.time() - binance_at), 3) if binance_at else None,
                    },
                },
                "series": {
                    "chainlink": compact(chainlink_points),
                    "binance": compact(binance_points),
                },
            }


def audit(event: str, detail: str = "") -> None:
    """Write only operational metadata; never order payloads or credentials."""
    AUDIT_LOG.parent.mkdir(exist_ok=True)
    entry = {
        "time": datetime.now(timezone.utc).isoformat(),
        "event": event,
        "detail": detail[:280],
    }
    with AUDIT_LOG.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=True) + "\n")


def configured() -> bool:
    return bool(os.getenv("POLYMARKET_PRIVATE_KEY") and os.getenv("POLYMARKET_FUNDER_ADDRESS"))


def armed() -> bool:
    return os.getenv("DASHBOARD_LIVE_TRADING") == "YES_I_UNDERSTAND"


def copy_armed() -> bool:
    """Keep a monitored follower unable to trade until it is explicitly armed."""
    return bool(COPY_TARGET_ADDRESS) and armed() and os.getenv("DASHBOARD_COPY_TRADING") == "YES_I_UNDERSTAND"


def address() -> str:
    return os.getenv("POLYMARKET_FUNDER_ADDRESS", "").strip()


def redacted_address(value: str) -> str:
    return f"{value[:6]}...{value[-4:]}" if len(value) > 12 else "已配置"


def data_get(path: str, params: dict[str, str], timeout: float = 15) -> Any:
    response = httpx.get(f"{DATA_API}{path}", params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()


def current_positions() -> list[dict[str, Any]]:
    payload = data_get("/positions", {"user": address(), "sizeThreshold": "0", "limit": "500"})
    return payload if isinstance(payload, list) else []


def account_summary() -> dict[str, Any]:
    """Return a small cached account header payload without exposing credentials."""
    global ACCOUNT_SUMMARY_CACHE
    with ACCOUNT_SUMMARY_LOCK:
        if ACCOUNT_SUMMARY_CACHE and time.time() - ACCOUNT_SUMMARY_CACHE[0] < ACCOUNT_SUMMARY_CACHE_SECONDS:
            return ACCOUNT_SUMMARY_CACHE[1]
        stale_payload = ACCOUNT_SUMMARY_CACHE[1] | {"stale": True} if ACCOUNT_SUMMARY_CACHE else None

    empty_payload = {
        "total_equity": "0",
        "cash_balance": "0",
        "position_value": "0",
        "position_count": 0,
        "today_order_count": 0,
        "today_realized_pnl": "0",
        "today_redeem_pnl": "0",
        "today_settlement_pnl": "0",
        "today_redeemed_usdc": "0",
        "as_of": datetime.now(timezone.utc).isoformat(),
        "stale": True,
    }
    try:
        positions = data_get("/positions", {"user": address(), "sizeThreshold": "0", "limit": "500"}, timeout=1.5)
        closed = data_get("/closed-positions", {"user": address(), "limit": "500"}, timeout=1.5)
        activity = data_get("/activity", {"user": address(), "limit": "500"}, timeout=1.5)
        value = data_get("/value", {"user": address()}, timeout=1.5)
    except Exception:  # noqa: BLE001
        return stale_payload or empty_payload
    positions = positions if isinstance(positions, list) else []
    value_row = value[0] if isinstance(value, list) and value else value
    position_value = number(value_row.get("value")) if isinstance(value_row, dict) else Decimal("0")
    try:
        cash_balance = collateral_balance()
    except Exception:  # noqa: BLE001
        cash_balance = number((ACCOUNT_SUMMARY_CACHE[1] if ACCOUNT_SUMMARY_CACHE else {}).get("cash_balance"))
    today_start = datetime.now(ACCOUNT_SUMMARY_TIMEZONE).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    closed_rows = closed if isinstance(closed, list) else []
    activity_rows = activity if isinstance(activity, list) else []
    today_orders = {
        str(row.get("transactionHash") or f"{row.get('asset')}:{row.get('timestamp')}:{row.get('side')}")
        for row in activity_rows
        if isinstance(row, dict) and str(row.get("type") or "").upper() == "TRADE" and number(row.get("timestamp")) >= today_start
    }
    buy_cost_by_slug: dict[str, Decimal] = {}
    today_redeem_by_slug: dict[str, Decimal] = {}
    for row in activity_rows:
        if not isinstance(row, dict):
            continue
        slug = str(row.get("slug") or row.get("eventSlug") or "")
        kind = str(row.get("type") or "").upper()
        if kind == "TRADE" and str(row.get("side") or "").upper() == "BUY":
            buy_cost_by_slug[slug] = buy_cost_by_slug.get(slug, Decimal("0")) + number(row.get("usdcSize"))
        if kind == "REDEEM" and number(row.get("timestamp")) >= today_start:
            today_redeem_by_slug[slug] = today_redeem_by_slug.get(slug, Decimal("0")) + number(row.get("usdcSize"))
    today_redeemed_usdc = sum(today_redeem_by_slug.values(), Decimal("0"))
    today_settlement_pnl = sum(
        (redeemed - buy_cost_by_slug.get(slug, Decimal("0")) for slug, redeemed in today_redeem_by_slug.items()),
        Decimal("0"),
    )
    local_today_start = datetime.fromtimestamp(today_start, timezone.utc).isoformat()
    try:
        with sqlite3.connect(ADAPTIVE_DB, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000) as db:
            db.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
            row = db.execute(
                """
                SELECT COALESCE(SUM(CAST(pnl AS REAL)), 0)
                FROM adaptive_trades
                WHERE settled = 1 AND created_at >= ?
                """,
                (local_today_start,),
            ).fetchone()
        local_settlement_pnl = Decimal(str(row[0] if row else 0))
    except Exception:  # noqa: BLE001
        local_settlement_pnl = Decimal("0")
    payload = {
        "total_equity": decimal_text(position_value + cash_balance),
        "cash_balance": decimal_text(cash_balance),
        "position_value": decimal_text(position_value),
        "position_count": len(positions),
        "today_order_count": len(today_orders),
        "today_realized_pnl": decimal_text(today_settlement_pnl),
        "today_redeem_pnl": decimal_text(today_settlement_pnl),
        "today_settlement_pnl": decimal_text(local_settlement_pnl),
        "today_redeemed_usdc": decimal_text(today_redeemed_usdc),
        "as_of": datetime.now(timezone.utc).isoformat(),
    }
    with ACCOUNT_SUMMARY_LOCK:
        ACCOUNT_SUMMARY_CACHE = (time.time(), payload)
    return payload


def collateral_balance() -> Decimal:
    try:
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
    except ImportError as exc:
        raise RuntimeError("缺少 py-clob-client-v2 交易依赖") from exc
    raw = client().get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL))
    balance = raw.get("balance") if isinstance(raw, dict) else 0
    return number(balance) / Decimal("1000000")


def client() -> Any:
    global AUTH_CLIENT
    if not configured():
        raise RuntimeError("缺少 Polymarket 本机凭证配置")
    with AUTH_CLIENT_LOCK:
        if AUTH_CLIENT is None:
            AUTH_CLIENT = build_authenticated_clob_client(
                host=CLOB_API,
                chain_id=137,
                private_key=os.environ["POLYMARKET_PRIVATE_KEY"],
                signature_type=int(os.getenv("POLYMARKET_SIGNATURE_TYPE", "2")),
                funder_address=address(),
            )
        return AUTH_CLIENT


def clean_order(order: Any) -> dict[str, Any]:
    raw = order if isinstance(order, dict) else getattr(order, "__dict__", {})
    return {
        "id": str(raw.get("id") or raw.get("orderID") or raw.get("order_id") or ""),
        "market": str(raw.get("market") or raw.get("asset_id") or raw.get("asset") or ""),
        "side": str(raw.get("side") or ""),
        "price": str(raw.get("price") or ""),
        "size": str(raw.get("original_size") or raw.get("size_matched") or raw.get("size") or ""),
        "matched": str(raw.get("size_matched") or raw.get("matched") or "0"),
        "status": str(raw.get("status") or "OPEN"),
        "created_at": str(raw.get("created_at") or raw.get("createdAt") or ""),
    }


def exception_detail(exc: Exception) -> str:
    detail = str(exc).strip()
    response = getattr(exc, "resp", None) or getattr(exc, "response", None)
    if response is not None:
        try:
            body = response.text
        except Exception:  # noqa: BLE001
            body = ""
        status = getattr(response, "status_code", "")
        if body:
            detail = f"{type(exc).__name__} status={status} body={body[:220]}"
    return detail or type(exc).__name__


def book_for(token_id: str, timeout: float = 10) -> dict[str, Any]:
    response = httpx.get(f"{CLOB_API}/book", params={"token_id": token_id}, headers=CLOB_HEADERS, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise RuntimeError("CLOB 盘口格式异常")
    return payload


def price_for(token_id: str, side: str, timeout: float = 0.7) -> Decimal:
    response = httpx.get(
        f"{CLOB_API}/price",
        params={"token_id": token_id, "side": side.upper()},
        headers=CLOB_HEADERS,
        timeout=timeout,
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        return Decimal("0")
    price = number(payload.get("price"))
    return price if Decimal("0") < price <= Decimal("1") else Decimal("0")


def best_price(levels: Any, direction: str) -> Decimal | None:
    prices = [number(level.get("price")) for level in levels if isinstance(level, dict)] if isinstance(levels, list) else []
    prices = [price for price in prices if Decimal("0") < price < Decimal("1")]
    if not prices:
        return None
    return max(prices) if direction == "bid" else min(prices)


def best_level(levels: Any, direction: str) -> dict[str, Any] | None:
    if not isinstance(levels, list):
        return None
    valid = [level for level in levels if isinstance(level, dict) and Decimal("0") < number(level.get("price")) < Decimal("1")]
    if not valid:
        return None
    return (max if direction == "bid" else min)(valid, key=lambda level: number(level.get("price")))


def check_geoblock() -> None:
    global GEOBLOCK_CHECKED_AT
    with GEOBLOCK_LOCK:
        if time.time() - GEOBLOCK_CHECKED_AT < 60:
            return
    response = httpx.get(GEO_API, timeout=10)
    response.raise_for_status()
    payload = response.json()
    if isinstance(payload, dict) and (payload.get("blocked") is True or payload.get("isBlocked") is True):
        raise RuntimeError("当前网络位置不允许进行 Polymarket 交易")
    with GEOBLOCK_LOCK:
        GEOBLOCK_CHECKED_AT = time.time()


def create_order(payload: dict[str, Any]) -> dict[str, Any]:
    if not armed():
        raise PermissionError("实盘执行桥未解锁。请在根目录 .env 设置 DASHBOARD_LIVE_TRADING=YES_I_UNDERSTAND 后重启桥接服务。")
    token_id = str(payload.get("token_id") or "").strip()
    side = str(payload.get("side") or "").upper()
    order_type = str(payload.get("order_type") or "GTC").upper()
    post_only = bool(payload.get("post_only"))
    try:
        price = number(payload.get("price"))
        size = number(payload.get("size"))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("价格或数量无效") from exc
    if not token_id.isdigit() or len(token_id) < 20:
        raise ValueError("无效的市场 token")
    if side not in {"BUY", "SELL"}:
        raise ValueError("订单方向必须为 BUY 或 SELL")
    if order_type not in {"GTC", "FOK", "FAK"}:
        raise ValueError("订单类型必须为 GTC、FOK 或 FAK")
    if not (Decimal("0") < price < Decimal("1")) or size <= 0:
        raise ValueError("价格必须在 0 到 1 之间，数量必须大于 0")

    check_geoblock()
    trusted_best_bid = number(payload.get("trusted_best_bid"))
    trusted_best_ask = number(payload.get("trusted_best_ask"))
    tick_size = number(payload.get("tick_size") or "0.01")
    min_order_size = number(payload.get("min_order_size") or "0")
    book: dict[str, Any] | None = None
    if (side == "BUY" and trusted_best_ask <= 0) or (side == "SELL" and trusted_best_bid <= 0) or tick_size <= 0:
        book = book_for(token_id)
        tick_size = number(book.get("tick_size") or "0.01")
        min_order_size = number(book.get("min_order_size") or "0")
    if tick_size <= 0 or (price / tick_size) != (price / tick_size).to_integral_value():
        raise ValueError(f"价格必须符合 {decimal_text(tick_size)} 的报价刻度")
    if min_order_size > 0 and size < min_order_size:
        raise ValueError(f"数量低于该市场最小下单份额 {decimal_text(min_order_size)} 股")
    best_bid = trusted_best_bid if trusted_best_bid > 0 else best_price((book or {}).get("bids"), "bid")
    best_ask = trusted_best_ask if trusted_best_ask > 0 else best_price((book or {}).get("asks"), "ask")
    if side == "BUY":
        notional = price * size
        if notional > MAX_ORDER_USDC:
            raise ValueError(f"单笔买入不得超过 ${decimal_text(MAX_ORDER_USDC)}")
        if best_ask is None:
            raise RuntimeError("当前没有可用卖盘，拒绝提交买入订单")
        if price > min(Decimal("0.99"), best_ask + MAX_SLIPPAGE):
            raise ValueError("限价高于当前卖一保护范围，请重新确认盘口")
    else:
        matching = [position for position in current_positions() if str(position.get("asset") or "") == token_id]
        available = sum((number(position.get("size")) for position in matching), Decimal("0"))
        if size > available:
            raise ValueError(f"卖出数量超过真实可用持仓（{decimal_text(available)} 股）")
        if best_bid is None:
            raise RuntimeError("当前没有可用买盘，拒绝提交卖出订单")
        if price < max(Decimal("0.01"), best_bid - MAX_SLIPPAGE):
            raise ValueError("限价低于当前买一保护范围，请重新确认盘口")

    try:
        from py_clob_client_v2 import OrderArgs, OrderType, Side as ClobSide
    except ImportError as exc:
        raise RuntimeError("缺少 py-clob-client-v2 交易依赖") from exc

    order_args = OrderArgs(
        token_id=token_id,
        price=float(price),
        size=float(size),
        side=ClobSide.BUY if side == "BUY" else ClobSide.SELL,
    )
    authenticated_client = client()
    response = authenticated_client.post_order(
        authenticated_client.create_order(order_args),
        getattr(OrderType, order_type),
        post_only=post_only,
    )
    raw = response if isinstance(response, dict) else {"response": str(response)}
    return {
        "accepted": bool(raw.get("success", True)),
        "order_id": str(raw.get("orderID") or raw.get("order_id") or ""),
        "message": str(raw.get("message") or "真实限价单已提交"),
        "order_type": order_type,
        "post_only": post_only,
        "matched": str(raw.get("size_matched") or raw.get("matched") or raw.get("takingAmount") or ""),
    }


def _json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _book_side(token_id: str, outcome: str) -> SideQuote:
    book = book_for(token_id)
    bids = book.get("bids") if isinstance(book.get("bids"), list) else []
    asks = book.get("asks") if isinstance(book.get("asks"), list) else []
    bid = best_price(bids, "bid") or Decimal("0")
    ask = best_price(asks, "ask") or Decimal("0")
    best_ask = min((level for level in asks if isinstance(level, dict)), key=lambda level: number(level.get("price")), default={})
    ask_shares = number(best_ask.get("size")) if isinstance(best_ask, dict) else Decimal("0")
    return SideQuote(
        outcome="UP" if outcome.casefold() == "up" else "DOWN",
        token_id=token_id,
        best_bid=bid,
        best_ask=ask,
        ask_shares=ask_shares,
    )


def _spot_proxy(asset: str) -> Decimal | None:
    """Supplemental real-time direction feed; Chainlink remains the resolver."""
    symbol = f"{asset.upper()}USDT"
    try:
        response = httpx.get("https://api.binance.com/api/v3/ticker/price", params={"symbol": symbol}, timeout=3)
        payload = response.json()
        price = number(payload.get("price")) if isinstance(payload, dict) else Decimal("0")
        return price if price > 0 else None
    except Exception:  # noqa: BLE001
        return None


@dataclass
class LiveTrade:
    asset: str
    interval: str
    epoch: int
    strategy: str
    outcome: str
    price: Decimal
    shares: Decimal
    boxed: bool
    opposite_price: Decimal | None
    created_at: str
    settled: bool = False
    pnl: Decimal | None = None
    settled_at: str | None = None


class CryptoTailBot:
    """Long-running local monitor for the two extracted public strategies.

    The external spot is a supplementary direction gate. Polymarket's market
    metadata still identifies Chainlink as the final resolution source.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.running = False
        self.mode = "tail"
        self.notional = BOT_DEFAULT_NOTIONAL
        self.last_error = ""
        self.last_scan_at: str | None = None
        self.events: list[dict[str, str]] = []
        self.snapshots: dict[str, dict[str, Any]] = {}
        self.live_trades: list[LiveTrade] = []
        self.locked_pair_profit = Decimal("0")
        self._epoch_spots: dict[tuple[str, int], Decimal] = {}
        self._entered: set[tuple[str, str, int]] = set()

    def _log(self, event: str, detail: str) -> None:
        row = {"time": datetime.now(timezone.utc).isoformat(), "event": event, "detail": detail[:260]}
        with self._lock:
            self.events = [row, *self.events][:80]
        audit(f"bot_{event}", detail)

    def _market(self, asset: str, interval: str, epoch: int, remaining: int) -> CryptoMarket | None:
        response = httpx.get(f"{GAMMA_API}/markets/slug/{asset}-updown-{interval}-{epoch}", timeout=3)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        raw = response.json()
        if not isinstance(raw, dict) or not raw.get("active") or raw.get("closed"):
            return None
        tokens = _json_list(raw.get("clobTokenIds"))
        outcomes = _json_list(raw.get("outcomes"))
        if len(tokens) != 2 or len(outcomes) != 2:
            return None
        by_outcome = {str(outcome).casefold(): str(token) for outcome, token in zip(outcomes, tokens, strict=True)}
        if "up" not in by_outcome or "down" not in by_outcome:
            return None
        with ThreadPoolExecutor(max_workers=2) as pool:
            up_future = pool.submit(_book_side, by_outcome["up"], "up")
            down_future = pool.submit(_book_side, by_outcome["down"], "down")
            up, down = up_future.result(), down_future.result()
        spot = _spot_proxy(asset)
        if spot is not None:
            self._epoch_spots.setdefault((asset, epoch), spot)
        start_spot = self._epoch_spots.get((asset, epoch))
        direction: str | None = None
        if start_spot is not None and spot is not None and spot != start_spot:
            direction = "UP" if spot > start_spot else "DOWN"
        return CryptoMarket(
            asset=asset.upper(),
            remaining_seconds=remaining,
            up=up,
            down=down,
            interval=interval,
            oracle_direction=direction,  # type: ignore[arg-type]
            oracle_source="Binance spot direction gate; Chainlink resolves",
        )

    @staticmethod
    def _snapshot(market: CryptoMarket) -> dict[str, Any]:
        return {
            "asset": market.asset,
            "interval": market.interval,
            "remaining_seconds": market.remaining_seconds,
            "oracle_direction": market.oracle_direction,
            "oracle_source": market.oracle_source,
            "up": {"bid": decimal_text(market.up.best_bid), "ask": decimal_text(market.up.best_ask), "depth": decimal_text(market.up.ask_shares)},
            "down": {"bid": decimal_text(market.down.best_bid), "ask": decimal_text(market.down.best_ask), "depth": decimal_text(market.down.ask_shares)},
        }

    def scan_once(self) -> None:
        if self.mode == "replica":
            self._scan_replica()
            return
        self._scan_tail()

    def _scan_tail(self) -> None:
        now = int(time.time())
        epoch = now // 300 * 300
        remaining = epoch + 300 - now
        markets: dict[str, CryptoMarket] = {}
        try:
            self._track_settlements()
            with ThreadPoolExecutor(max_workers=len(BOT_ASSETS)) as pool:
                futures = {asset: pool.submit(self._market, asset, "5m", epoch, remaining) for asset in BOT_ASSETS}
                for asset, future in futures.items():
                    value = future.result()
                    if value is not None:
                        markets[asset] = value
            with self._lock:
                self.last_scan_at = datetime.now(timezone.utc).isoformat()
                self.snapshots = {f"{asset}-5m": self._snapshot(market) for asset, market in markets.items()}
                self.last_error = ""
            if not markets:
                self._log("scan_empty", "current 5m markets not available")
                return
            settings = TailSettings()
            if not settings.entry_remaining_min <= remaining <= settings.entry_remaining_max:
                return
            # Live scope is intentionally BTC/ETH only: their cross-asset gate
            # is part of the extracted DextersSlab strategy.
            for asset in ("btc", "eth"):
                market = markets.get(asset)
                if market is None:
                    continue
                key = (asset, "5m", epoch)
                if key in self._entered:
                    continue
                shares = (self.notional / Decimal("0.99")).quantize(Decimal("0.01"))
                decision = boxed_pair(market, shares, settings)
                if decision is None:
                    peer = markets.get("eth" if asset == "btc" else "btc")
                    decision = confirmed_tail_entry(market, peer, settings)
                if decision is not None:
                    self._execute_live(epoch, "5m", decision)
        except Exception as exc:  # noqa: BLE001
            self.last_error = str(exc)
            self._log("scan_error", type(exc).__name__)

    def _scan_replica(self) -> None:
        """Scan only the public account's verifiable paired-leg pattern.

        The account also has broad directional inventory. That component cannot
        be recovered from fills alone, so it is intentionally excluded here.
        """
        now = int(time.time())
        requests: list[tuple[str, str, int, int]] = []
        for interval, seconds in REPLICA_INTERVALS:
            epoch = now // seconds * seconds
            remaining = epoch + seconds - now
            requests.extend((asset, interval, epoch, remaining) for asset in BOT_ASSETS)
        try:
            self._track_settlements()
            with ThreadPoolExecutor(max_workers=len(requests)) as pool:
                futures = {
                    (asset, interval, epoch): pool.submit(self._market, asset, interval, epoch, remaining)
                    for asset, interval, epoch, remaining in requests
                }
                markets: dict[tuple[str, str, int], CryptoMarket] = {}
                for key, future in futures.items():
                    market = future.result()
                    if market is not None:
                        markets[key] = market
            with self._lock:
                self.last_scan_at = datetime.now(timezone.utc).isoformat()
                self.snapshots = {
                    f"{asset}-{interval}": self._snapshot(market)
                    for (asset, interval, _epoch), market in markets.items()
                }
                self.last_error = ""
            settings = ReplicaBoxSettings()
            for (asset, interval, epoch), market in markets.items():
                key = (asset, interval, epoch)
                if key in self._entered:
                    continue
                pair_cost = market.up.best_ask + market.down.best_ask
                if pair_cost <= 0:
                    continue
                shares = (self.notional / pair_cost).to_integral_value(rounding=ROUND_DOWN)
                decision = replica_boxed_pair(market, shares, settings)
                if decision is not None:
                    self._execute_live(epoch, interval, decision)
        except Exception as exc:  # noqa: BLE001
            self.last_error = str(exc)
            self._log("replica_scan_error", type(exc).__name__)

    def _track_settlements(self) -> None:
        """Use Gamma's final 0/1 outcome prices; never infer settlement from spot."""
        with self._lock:
            pending = [trade for trade in self.live_trades if not trade.settled and not trade.boxed]
        for trade in pending:
            try:
                slug = f"{trade.asset.casefold()}-updown-{trade.interval}-{trade.epoch}"
                response = httpx.get(f"{GAMMA_API}/markets/slug/{slug}", timeout=6)
                response.raise_for_status()
                raw = response.json()
                outcomes = _json_list(raw.get("outcomes")) if isinstance(raw, dict) else []
                prices = _json_list(raw.get("outcomePrices")) if isinstance(raw, dict) else []
                price_by_outcome = {str(outcome).upper(): number(price) for outcome, price in zip(outcomes, prices, strict=False)}
                result = price_by_outcome.get(trade.outcome, Decimal("0.5"))
                if result not in {Decimal("0"), Decimal("1")}:
                    continue
                pnl = trade.shares * (result - trade.price)
                with self._lock:
                    trade.settled = True
                    trade.pnl = pnl
                    trade.settled_at = datetime.now(timezone.utc).isoformat()
                self._log("settlement_seen", f"{trade.asset} {trade.outcome} result {result}; P/L ${pnl:.2f} before redemption")
            except Exception as exc:  # noqa: BLE001
                self._log("settle_wait", f"{trade.asset}: {type(exc).__name__}")

    def _execute_live(self, epoch: int, interval: str, decision: EntryDecision) -> None:
        asset = decision.asset.casefold()
        key = (asset, interval, epoch)
        if key in self._entered:
            return
        # The CLOB validates the BUY maker amount to cents. At a 97-99c
        # price, whole shares keep both price * size and the requested USDC
        # amount on valid precision boundaries while remaining below the cap.
        shares = (self.notional / decision.price).to_integral_value(rounding=ROUND_DOWN)
        if shares <= 0:
            return
        order_type = "FOK" if self.mode == "replica" and decision.boxed else "FAK"
        try:
            first = create_order({"token_id": decision.token_id, "side": "BUY", "price": decimal_text(decision.price), "size": decimal_text(shares), "order_type": order_type})
        except Exception as exc:  # noqa: BLE001
            self._entered.add(key)
            self._log("live_rejected", f"{decision.asset} {decision.outcome}: {type(exc).__name__}")
            return
        if not first.get("accepted"):
            self._log("live_rejected", f"{decision.asset} {decision.outcome}: {first.get('message')}")
            self._entered.add(key)
            return
        if decision.boxed and decision.opposite_token_id and decision.opposite_price is not None:
            try:
                second = create_order({"token_id": decision.opposite_token_id, "side": "BUY", "price": decimal_text(decision.opposite_price), "size": decimal_text(shares), "order_type": order_type})
            except Exception as exc:  # noqa: BLE001
                self._log("box_leg_failed", f"{decision.asset} opposite FAK rejected after first leg: {type(exc).__name__}")
                self._entered.add(key)
                return
            if not second.get("accepted"):
                self._log("box_leg_failed", f"{decision.asset} opposite FAK rejected after first leg; manual exit required")
                self._entered.add(key)
                return
        self._entered.add(key)
        trade = LiveTrade(
            asset=decision.asset,
            interval=interval,
            epoch=epoch,
            strategy=self.mode,
            outcome=decision.outcome,
            price=decision.price,
            shares=shares,
            boxed=decision.boxed,
            opposite_price=decision.opposite_price,
            created_at=datetime.now(timezone.utc).isoformat(),
        )
        with self._lock:
            self.live_trades = [trade, *self.live_trades][:100]
            if decision.boxed and decision.opposite_price is not None:
                self.locked_pair_profit += shares * (Decimal("1") - decision.price - decision.opposite_price)
        kind = "boxed" if decision.boxed else "snipe"
        self._log(f"live_{order_type.casefold()}", f"{kind} {decision.asset} {decision.outcome} @ {decision.price}; {decision.reason}")

    def _loop(self) -> None:
        execution = "FOK paired boxes" if self.mode == "replica" else "FAK tail entries"
        self._log("started", f"{self.mode}; {execution}; per trade ${self.notional}")
        try:
            while not self._stop.is_set():
                self.scan_once()
                remaining = 300 - int(time.time()) % 300
                self._stop.wait(1 if 10 <= remaining <= 55 else 3)
        finally:
            with self._lock:
                self.running = False
            self._log("stopped", "monitor stopped")

    def start(self, notional: Any = None, mode: Any = None) -> dict[str, Any]:
        requested = number(notional) if notional not in (None, "") else BOT_DEFAULT_NOTIONAL
        requested_mode = str(mode or "tail").casefold()
        if requested_mode not in {"tail", "replica"}:
            raise ValueError("未知策略模式")
        if requested <= 0 or requested > BOT_MAX_NOTIONAL:
            raise ValueError(f"实盘单笔金额必须在 $0 到 ${decimal_text(BOT_MAX_NOTIONAL)} 之间")
        if not armed():
            raise PermissionError("实盘执行桥未解锁，拒绝启动自动交易")
        with self._lock:
            if self.running:
                if self.mode != requested_mode:
                    raise ValueError("请先停止当前策略，再切换执行模式")
                return self.status()
            self.mode = requested_mode
            self.notional = requested
            self.last_error = ""
            self._stop.clear()
            self.running = True
            self._thread = threading.Thread(target=self._loop, name="crypto-tail-bot", daemon=True)
            self._thread.start()
        return self.status()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        return self.status()

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self.running,
                "mode": self.mode,
                "notional_usdc": decimal_text(self.notional),
                "max_notional_usdc": decimal_text(BOT_MAX_NOTIONAL),
                "live_eligible": armed(),
                "strategy_name": "账户复现：低于 95c 的配对腿" if self.mode == "replica" else "97-99c 尾盘确认",
                "live_blocker": (
                    "仅执行实时两腿卖一加缓冲低于 95c 的配对；两张 FOK 并非原子交易，第二腿失败会留下单腿风险。"
                    if self.mode == "replica"
                    else "使用 Binance 方向门槛、Polymarket Chainlink 结算市场与 FAK 限价执行；双腿 boxed pair 仍存在顺序成交风险。"
                ),
                "last_scan_at": self.last_scan_at,
                "last_error": self.last_error or None,
                "snapshots": self.snapshots,
                "events": self.events,
                "trades": [
                    {
                        **asdict(trade),
                        "price": decimal_text(trade.price),
                        "shares": decimal_text(trade.shares),
                        "opposite_price": decimal_text(trade.opposite_price) if trade.opposite_price is not None else None,
                    }
                    for trade in self.live_trades
                ],
                "locked_pair_profit": decimal_text(self.locked_pair_profit),
                "realized_pnl": decimal_text(sum(((trade.pnl or Decimal("0")) for trade in self.live_trades), Decimal("0"))),
            }


TAIL_BOT = CryptoTailBot()


def _activity_time(row: dict[str, Any]) -> datetime | None:
    value = row.get("timestamp")
    try:
        timestamp = float(value)
        if timestamp > 10_000_000_000:
            timestamp /= 1000
        return datetime.fromtimestamp(timestamp, tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return None


def _activity_key(row: dict[str, Any]) -> str:
    return "|".join(str(row.get(field) or "") for field in ("transactionHash", "asset", "side", "price", "size", "timestamp"))


class CopyFollower:
    """Public-activity follower with strict time, price, and amount gates.

    The Data API is a delayed public feed, so this deliberately refuses to
    backfill activity observed at startup and only uses FAK orders when a new
    activity row is still fresh enough to inspect.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.running = False
        self.notional = COPY_DEFAULT_NOTIONAL
        self.last_error = ""
        self.last_poll_at: str | None = None
        self.latest_event_age_seconds: float | None = None
        self.events: list[dict[str, str]] = []
        self.trades: list[dict[str, Any]] = []
        self._seen_activity: set[str] = set()
        self._handled_markets: set[str] = set()
        self._primed = False

    def _log(self, event: str, detail: str) -> None:
        row = {"time": datetime.now(timezone.utc).isoformat(), "event": event, "detail": detail[:260]}
        with self._lock:
            self.events = [row, *self.events][:80]
        audit(f"copy_{event}", detail)

    def _fetch_activity(self) -> list[dict[str, Any]]:
        if not COPY_TARGET_ADDRESS:
            self.last_error = "copy target address is not configured"
            return []
        response = httpx.get(
            f"{DATA_API}/activity",
            params={"user": COPY_TARGET_ADDRESS, "limit": "50"},
            headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
            timeout=8,
        )
        response.raise_for_status()
        payload = response.json()
        return [row for row in payload if isinstance(row, dict)] if isinstance(payload, list) else []

    @staticmethod
    def _record_time(row: dict[str, Any]) -> str:
        event_time = _activity_time(row)
        return event_time.isoformat() if event_time else ""

    def _candidate(self, row: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        if str(row.get("type") or "").upper() != "TRADE" or str(row.get("side") or "").upper() != "BUY":
            return None, "not a buy trade"
        slug = str(row.get("slug") or "").casefold()
        match = COPY_SLUG.fullmatch(slug)
        if not match:
            return None, "outside crypto 5m/15m allowlist"
        event_time = _activity_time(row)
        if event_time is None:
            return None, "missing trade timestamp"
        age = (datetime.now(timezone.utc) - event_time).total_seconds()
        if age < -5 or age > COPY_MAX_EVENT_AGE_SECONDS:
            return None, f"public event age {age:.1f}s outside limit"
        duration = 300 if match.group(2) == "5m" else 900
        remaining = int(match.group(3)) + duration - int(time.time())
        if not COPY_MIN_REMAINING_SECONDS <= remaining < duration:
            return None, f"{remaining}s remaining outside entry window"
        outcome = str(row.get("outcome") or "").upper()
        target_price = number(row.get("price"))
        if outcome not in {"UP", "DOWN"} or not Decimal("0") < target_price < Decimal("1"):
            return None, "invalid outcome or target price"

        response = httpx.get(f"{GAMMA_API}/markets/slug/{slug}", timeout=6)
        if response.status_code == 404:
            return None, "market not found"
        response.raise_for_status()
        market = response.json()
        if not isinstance(market, dict) or not market.get("active") or market.get("closed"):
            return None, "market is not active"
        outcomes = _json_list(market.get("outcomes"))
        tokens = _json_list(market.get("clobTokenIds"))
        token_by_outcome = {str(name).upper(): str(token) for name, token in zip(outcomes, tokens, strict=False)}
        token_id = token_by_outcome.get(outcome)
        if not token_id:
            return None, "outcome token unavailable"

        book = book_for(token_id)
        asks = book.get("asks") if isinstance(book.get("asks"), list) else []
        ask = best_price(asks, "ask")
        if ask is None:
            return None, "no executable ask"
        if ask > min(Decimal("0.99"), target_price + COPY_MAX_SLIPPAGE):
            return None, f"ask {decimal_text(ask)} exceeds target-price gate"
        best_ask = min((level for level in asks if isinstance(level, dict)), key=lambda level: number(level.get("price")), default={})
        ask_size = number(best_ask.get("size")) if isinstance(best_ask, dict) else Decimal("0")
        minimum_size = number(book.get("min_order_size") or "5")
        shares = (self.notional / ask).to_integral_value(rounding=ROUND_DOWN)
        if shares < minimum_size:
            return None, f"${decimal_text(self.notional)} is below {decimal_text(minimum_size)}-share minimum at {decimal_text(ask)}"
        if shares > ask_size:
            return None, "best ask depth is insufficient"
        return {
            "slug": slug,
            "token_id": token_id,
            "outcome": outcome,
            "target_price": target_price,
            "price": ask,
            "shares": shares,
            "event_time": event_time,
            "remaining": remaining,
            "age": age,
        }, ""

    def scan_once(self) -> None:
        try:
            rows = self._fetch_activity()
            now = datetime.now(timezone.utc)
            newest = max((_activity_time(row) for row in rows if _activity_time(row)), default=None)
            with self._lock:
                self.last_poll_at = now.isoformat()
                self.latest_event_age_seconds = round((now - newest).total_seconds(), 1) if newest else None
                unseen = [row for row in rows if _activity_key(row) not in self._seen_activity]
                self._seen_activity.update(_activity_key(row) for row in rows)
                if len(self._seen_activity) > 500:
                    self._seen_activity = {_activity_key(row) for row in rows}
                initial = not self._primed
                self._primed = True
                self.last_error = ""
            if initial:
                self._log("primed", f"recorded {len(rows)} existing public activities; historical rows will not be copied")
                return
            for row in sorted(unseen, key=lambda item: _activity_time(item) or now):
                candidate, reason = self._candidate(row)
                if candidate is None:
                    if str(row.get("side") or "").upper() == "BUY" and reason != "not a buy trade":
                        self._log("skipped", reason)
                    continue
                slug = str(candidate["slug"])
                with self._lock:
                    if slug in self._handled_markets:
                        continue
                    self._handled_markets.add(slug)
                trade = {
                    "slug": slug,
                    "outcome": candidate["outcome"],
                    "target_price": decimal_text(candidate["target_price"]),
                    "price": decimal_text(candidate["price"]),
                    "shares": decimal_text(candidate["shares"]),
                    "event_time": candidate["event_time"].isoformat(),
                    "observed_at": now.isoformat(),
                    "delay_seconds": round(candidate["age"], 1),
                    "remaining_seconds": candidate["remaining"],
                    "status": "signal",
                    "message": "monitor-only: copy execution is locked",
                    "order_id": "",
                }
                if copy_armed():
                    try:
                        result = create_order({
                            "token_id": candidate["token_id"], "side": "BUY", "price": decimal_text(candidate["price"]),
                            "size": decimal_text(candidate["shares"]), "order_type": "FAK",
                        })
                        trade["status"] = "submitted" if result.get("accepted") else "rejected"
                        trade["message"] = str(result.get("message") or "")
                        trade["order_id"] = str(result.get("order_id") or "")
                        self._log("submitted" if result.get("accepted") else "rejected", f"{slug} {candidate['outcome']} FAK; public delay {candidate['age']:.1f}s")
                    except Exception as exc:  # noqa: BLE001
                        trade["status"] = "rejected"
                        trade["message"] = str(exc)
                        self._log("rejected", f"{slug} {candidate['outcome']}: {type(exc).__name__}")
                else:
                    self._log("signal", f"{slug} {candidate['outcome']} @ {decimal_text(candidate['price'])}; copy execution locked")
                with self._lock:
                    self.trades = [trade, *self.trades][:100]
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self.last_error = str(exc)
            self._log("poll_error", type(exc).__name__)

    def _loop(self) -> None:
        self._log("started", f"public activity polling every {COPY_POLL_SECONDS:g}s; per order ${decimal_text(self.notional)}")
        try:
            while not self._stop.is_set():
                self.scan_once()
                self._stop.wait(COPY_POLL_SECONDS)
        finally:
            with self._lock:
                self.running = False
            self._log("stopped", "follower stopped")

    def start(self, notional: Any = None) -> dict[str, Any]:
        requested = number(notional) if notional not in (None, "") else COPY_DEFAULT_NOTIONAL
        if requested <= 0 or requested > COPY_MAX_NOTIONAL:
            raise ValueError(f"跟单单笔金额必须在 $0 到 ${decimal_text(COPY_MAX_NOTIONAL)} 之间")
        with self._lock:
            if self.running:
                return self.status()
            self.notional = requested
            self.last_error = ""
            self._stop.clear()
            self.running = True
            self._thread = threading.Thread(target=self._loop, name="polymarket-copy-follower", daemon=True)
            self._thread.start()
        return self.status()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        return self.status()

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self.running,
                "target_username": COPY_TARGET_USERNAME,
                "target_address": redacted_address(COPY_TARGET_ADDRESS),
                "notional_usdc": decimal_text(self.notional),
                "max_notional_usdc": decimal_text(COPY_MAX_NOTIONAL),
                "live_eligible": copy_armed(),
                "live_blocker": "需要同时设置 DASHBOARD_LIVE_TRADING 与 DASHBOARD_COPY_TRADING 为 YES_I_UNDERSTAND 后重启桥接服务。",
                "poll_seconds": COPY_POLL_SECONDS,
                "max_event_age_seconds": COPY_MAX_EVENT_AGE_SECONDS,
                "min_remaining_seconds": COPY_MIN_REMAINING_SECONDS,
                "max_slippage": decimal_text(COPY_MAX_SLIPPAGE),
                "last_poll_at": self.last_poll_at,
                "latest_event_age_seconds": self.latest_event_age_seconds,
                "last_error": self.last_error or None,
                "events": self.events,
                "trades": self.trades,
            }


COPY_FOLLOWER = CopyFollower()


def _private_key_address() -> str:
    try:
        from eth_account import Account
        return str(Account.from_key(os.environ["POLYMARKET_PRIVATE_KEY"]).address)
    except Exception:  # noqa: BLE001
        return ""


class AutoRedeemer:
    """Periodic settlement scanner; direct redeem is blocked for proxy wallets."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_scan_at: str | None = None
        self.last_error = ""
        self.running = False
        self.interval_seconds = AUTO_REDEEM_INTERVAL_SECONDS

    @staticmethod
    @contextmanager
    def _connect():
        ADAPTIVE_DB.parent.mkdir(exist_ok=True)
        db = sqlite3.connect(ADAPTIVE_DB, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
        db.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _log(self, event: str, detail: str) -> None:
        stamp = datetime.now(timezone.utc).isoformat()
        try:
            with self._connect() as db:
                db.execute(
                    "INSERT INTO adaptive_events(created_at, event, detail) VALUES(?,?,?)",
                    (stamp, event, detail[:260]),
                )
        except Exception:  # noqa: BLE001
            pass
        audit(f"auto_redeem_{event}", detail)

    def _record(self, row: dict[str, str]) -> None:
        with self._connect() as db:
            db.execute(
                """
                INSERT OR IGNORE INTO auto_redemptions(
                    checked_at, slug, condition_id, token_id, outcome, winner, size, status, detail, tx_hash
                ) VALUES(?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    datetime.now(timezone.utc).isoformat(),
                    row["slug"],
                    row["condition_id"],
                    row["token_id"],
                    row["outcome"],
                    row["winner"],
                    row["size"],
                    row["status"],
                    row["detail"],
                    row.get("tx_hash", ""),
                ),
            )

    def scan_once(self) -> dict[str, int]:
        counts = {"checked": 0, "redeem_ready": 0, "lost": 0, "blocked": 0}
        private_address = _private_key_address()
        direct_wallet = private_address and private_address.casefold() == address().casefold()
        positions = current_positions()
        for position in positions:
            slug = str(position.get("slug") or "")
            token_id = str(position.get("asset") or "")
            outcome = str(position.get("outcome") or "").upper()
            condition_id = str(position.get("conditionId") or "")
            size = number(position.get("size"))
            if not slug or not token_id or size <= 0:
                continue
            try:
                response = httpx.get(f"{GAMMA_API}/markets/slug/{slug}", timeout=6)
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                raw = response.json()
                outcomes = _json_list(raw.get("outcomes")) if isinstance(raw, dict) else []
                prices = _json_list(raw.get("outcomePrices")) if isinstance(raw, dict) else []
                final = {str(item).upper(): number(price) for item, price in zip(outcomes, prices, strict=False)}
                winners = [item for item, price in final.items() if price == Decimal("1")]
                if len(winners) != 1:
                    continue
                counts["checked"] += 1
                winner = winners[0]
                if outcome != winner:
                    counts["lost"] += 1
                    self._record({
                        "slug": slug, "condition_id": condition_id, "token_id": token_id,
                        "outcome": outcome, "winner": winner, "size": decimal_text(size),
                        "status": "lost", "detail": "position resolved to losing outcome",
                    })
                    continue
                if not bool(position.get("redeemable")):
                    self._record({
                        "slug": slug, "condition_id": condition_id, "token_id": token_id,
                        "outcome": outcome, "winner": winner, "size": decimal_text(size),
                        "status": "winner_wait_redeemable", "detail": "official winner but data-api not yet redeemable",
                    })
                    continue
                counts["redeem_ready"] += 1
                if not AUTO_REDEEM_ARMED:
                    counts["blocked"] += 1
                    detail = "set DASHBOARD_AUTO_REDEEM=YES_I_UNDERSTAND to allow automatic redeem attempts"
                    status = "blocked_not_armed"
                elif not direct_wallet:
                    counts["blocked"] += 1
                    detail = "funder is a proxy wallet; direct redeemPositions from private key address cannot redeem proxy-held tokens"
                    status = "blocked_proxy_wallet"
                else:
                    counts["blocked"] += 1
                    detail = "direct wallet redeem transaction builder not enabled in this bridge"
                    status = "blocked_direct_builder_missing"
                self._record({
                    "slug": slug, "condition_id": condition_id, "token_id": token_id,
                    "outcome": outcome, "winner": winner, "size": decimal_text(size),
                    "status": status, "detail": detail,
                })
            except Exception as exc:  # noqa: BLE001
                self.last_error = exception_detail(exc)
        self.last_scan_at = datetime.now(timezone.utc).isoformat()
        self._log("scan", f"checked={counts['checked']} ready={counts['redeem_ready']} lost={counts['lost']} blocked={counts['blocked']}")
        return counts

    def _loop(self) -> None:
        self.running = True
        try:
            while not self._stop.is_set():
                try:
                    self.scan_once()
                    self.last_error = ""
                except Exception as exc:  # noqa: BLE001
                    self.last_error = exception_detail(exc)
                    self._log("error", self.last_error)
                self._stop.wait(max(60, self.interval_seconds))
        finally:
            self.running = False

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="auto-redeemer", daemon=True)
        self._thread.start()

    def status(self) -> dict[str, Any]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT status, COUNT(*) FROM auto_redemptions GROUP BY status"
            ).fetchall()
            recent = [
                dict(zip(("checked_at", "slug", "outcome", "winner", "size", "status", "detail"), row, strict=True))
                for row in db.execute(
                    "SELECT checked_at, slug, outcome, winner, size, status, detail FROM auto_redemptions ORDER BY id DESC LIMIT 8"
                )
            ]
            worker_row = db.execute(
                "SELECT value FROM bot_state WHERE key = 'settlement_worker'"
            ).fetchone()
        worker: dict[str, Any] = {}
        if worker_row:
            try:
                worker = json.loads(str(worker_row[0]))
            except json.JSONDecodeError:
                worker = {}
        updated_at = str(worker.get("updated_at") or "")
        try:
            heartbeat_age = max(0, time.time() - datetime.fromisoformat(updated_at).timestamp())
        except ValueError:
            heartbeat_age = None
        worker_running = bool(
            worker.get("running")
            and heartbeat_age is not None
            and heartbeat_age <= max(90, int(worker.get("interval_seconds") or 30) * 3)
        )
        return {
            "running": worker_running,
            "state": worker.get("state") or "unavailable",
            "pid": worker.get("pid"),
            "interval_seconds": int(worker.get("interval_seconds") or self.interval_seconds),
            "armed": AUTO_REDEEM_ARMED,
            "mode": worker.get("redemption_transport") or "safe_auto",
            "heartbeat_age_seconds": round(heartbeat_age, 1) if heartbeat_age is not None else None,
            "last_scan_at": worker.get("last_scan_at"),
            "last_error": worker.get("last_error"),
            "summary": worker.get("summary") or {},
            "counts": {str(key): int(value or 0) for key, value in rows},
            "recent": recent,
        }


AUTO_REDEEMER = AutoRedeemer()


@dataclass
class AdaptiveTrade:
    asset: str
    interval: str
    epoch: int
    condition_id: str
    token_id: str
    outcome: str
    variant: str
    price: Decimal
    shares: Decimal
    created_at: str
    settled: bool = False
    pnl: Decimal | None = None


class Adaptive15mBot:
    """Four equal 5-minute predictor scanners."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._scan_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.running = False
        self.notional = ADAPTIVE_DEFAULT_NOTIONAL
        self.last_error = ""
        self.last_scan_at: str | None = None
        self.events: list[dict[str, str]] = []
        self.manual_orders: list[dict[str, str]] = []
        self.snapshot: dict[str, Any] = {}
        self.active: list[AdaptiveTrade] = []
        self._signal_log_seen: dict[tuple[int, str, str, str, str, str], float] = {}
        self._signal_stability: dict[tuple[int, str, str, str], tuple[int, float]] = {}
        self._next_epoch = 0
        self.duration_seconds = 0
        self.stop_at: float | None = None
        self.session_started_at: float | None = None
        self._stream = MarketWebSocket()
        self._prices = CryptoPriceStream()
        self._prices.start()
        self._market_cache_lock = threading.RLock()
        self._market_cache: dict[tuple[str, str, int], tuple[CryptoMarket, str]] = {}
        self._start_spot_cache: dict[tuple[str, int], Decimal] = {}
        self._settlement_open_cache: dict[tuple[str, int], Decimal] = {}
        self._settlement_open_fetch_seen: dict[tuple[str, int], float] = {}
        self._prefetch_lock = threading.Lock()
        self._prefetched_epochs: dict[tuple[str, int], float] = {}
        self._quote_pump_stop = threading.Event()
        self._quote_pump_thread: threading.Thread | None = None
        self._book_poll_thread: threading.Thread | None = None
        self._fill_watch_stop = threading.Event()
        self._fill_backfill_lock = threading.Lock()
        self._last_fill_backfill_at = 0.0
        self._label_lock = threading.Lock()
        self._resolve_lock = threading.Lock()
        self._winner_cache: dict[tuple[str, str, int], tuple[float, str | None]] = {}
        self._winner_prefetch_lock = threading.Lock()
        self._winner_prefetch_seen: dict[tuple[str, str, int], float] = {}
        self._probability_cache_lock = threading.RLock()
        self._probability_cache: dict[tuple[str, int, int], tuple[float, dict[str, Any]]] = {}
        self._simulation_cache_lock = threading.RLock()
        self._simulation_cache: tuple[float, Decimal, dict[str, Any]] | None = None
        self._simulation_refresh_lock = threading.Lock()
        self._order_sections_cache_lock = threading.RLock()
        self._order_sections_refresh_lock = threading.Lock()
        self._order_sections_cache: tuple[float, int, list[dict[str, Any]]] | None = None
        self._review_stop = threading.Event()
        self._review_thread: threading.Thread | None = None
        self._lead_calibration_stop = threading.Event()
        self._lead_calibration_thread: threading.Thread | None = None
        self._lead_lock = threading.RLock()
        self._lead_params: dict[str, Decimal] = dict(LEAD_SECONDS_BY_ASSET)
        self._lead_status: dict[str, Any] = {
            "running": False,
            "last_calibrated_at": None,
            "last_error": None,
            "interval_seconds": LEAD_CALIBRATION_INTERVAL_SECONDS,
            "lookback_seconds": LEAD_CALIBRATION_LOOKBACK_SECONDS,
            "min_coverage_seconds": LEAD_CALIBRATION_MIN_COVERAGE_SECONDS,
            "params": {asset: decimal_text(value) for asset, value in self._lead_params.items()},
        }
        self._last_resolve_at = 0.0
        self._last_label_at = 0.0
        self._init_db()
        self._load_lead_params()
        self.active = self._load_active_trades()
        self.events = self._event_history()
        self._restore_run_state()
        self._start_post_startup_restore()
        self._start_lead_calibration_loop()
        self._start_strategy_review_loop()
        self._start_fill_watch_loop()

    @staticmethod
    @contextmanager
    def _connect():
        ADAPTIVE_DB.parent.mkdir(exist_ok=True)
        db = sqlite3.connect(ADAPTIVE_DB, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
        db.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _load_active_trades(self) -> list[AdaptiveTrade]:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT asset, interval, epoch, condition_id, token_id, outcome, variant, price, shares, created_at
                FROM adaptive_trades
                WHERE settled = 0
                ORDER BY id
                """
            ).fetchall()
        return [
            AdaptiveTrade(
                str(asset), str(interval), int(epoch), str(condition_id), str(token_id),
                str(outcome), str(variant), number(price), number(shares), str(created_at),
            )
            for asset, interval, epoch, condition_id, token_id, outcome, variant, price, shares, created_at in rows
        ]

    def _restore_price_history_from_observations(self) -> None:
        cutoff = datetime.fromtimestamp(
            time.time() - LEAD_CALIBRATION_LOOKBACK_SECONDS - 30,
            timezone.utc,
        ).isoformat()
        chainlink_points: dict[str, list[tuple[float, Decimal]]] = {asset: [] for asset in ADAPTIVE_ASSETS}
        binance_points: dict[str, list[tuple[float, Decimal]]] = {asset: [] for asset in ADAPTIVE_ASSETS}
        try:
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT observed_at, payload_json
                    FROM observations
                    WHERE observed_at >= ?
                    ORDER BY id ASC
                    """,
                    (cutoff,),
                ).fetchall()
            for observed_at, payload_json in rows:
                try:
                    stamp = datetime.fromisoformat(str(observed_at)).timestamp()
                    payload = json.loads(str(payload_json))
                except (TypeError, ValueError, json.JSONDecodeError):
                    continue
                markets = payload.get("markets") if isinstance(payload, dict) else None
                if not isinstance(markets, dict):
                    continue
                for key, market in markets.items():
                    if not isinstance(market, dict):
                        continue
                    raw_asset = str(market.get("asset") or str(key).split("-", 1)[0])
                    match = re.match(r"([A-Za-z]+)", raw_asset)
                    asset = (match.group(1) if match else raw_asset).casefold()
                    if asset not in ADAPTIVE_ASSETS:
                        continue
                    chainlink_price = number(market.get("settlement_spot") or market.get("spot"))
                    binance_price = number(market.get("binance_spot"))
                    if chainlink_price > 0:
                        chainlink_points[asset].append((stamp, chainlink_price))
                    if binance_price > 0:
                        binance_points[asset].append((stamp, binance_price))
            restored_chainlink = self._prices.seed_history("chainlink", chainlink_points)
            restored_binance = self._prices.seed_history("binance", binance_points)
            if restored_chainlink or restored_binance:
                self._log("price_history_restored", f"chainlink={restored_chainlink} binance={restored_binance}")
        except Exception as exc:  # noqa: BLE001
            self._log("price_history_restore_error", exception_detail(exc))

    def _start_post_startup_restore(self) -> None:
        def worker() -> None:
            self._restore_price_history_from_observations()
            self._backfill_manual_trade_ledger()

        threading.Thread(target=worker, name="adaptive-post-startup-restore", daemon=True).start()

    def _init_db(self) -> None:
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS rounds (
                    epoch INTEGER PRIMARY KEY, variant TEXT NOT NULL, start_spot TEXT NOT NULL,
                    params_json TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT NOT NULL,
                    settled_at TEXT, note TEXT
                );
                CREATE TABLE IF NOT EXISTS observations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, epoch INTEGER NOT NULL, observed_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS adaptive_trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, epoch INTEGER NOT NULL, asset TEXT NOT NULL,
                    interval TEXT NOT NULL DEFAULT '5m',
                    condition_id TEXT NOT NULL, token_id TEXT NOT NULL, outcome TEXT NOT NULL,
                    variant TEXT NOT NULL, price TEXT NOT NULL, shares TEXT NOT NULL,
                    created_at TEXT NOT NULL, settled INTEGER NOT NULL DEFAULT 0, pnl TEXT
                );
                CREATE TABLE IF NOT EXISTS evolutions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, epoch INTEGER NOT NULL, observed_at TEXT NOT NULL,
                    selected_variant TEXT NOT NULL, rationale TEXT NOT NULL, realized_pnl TEXT
                );
                CREATE TABLE IF NOT EXISTS ml_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    epoch INTEGER NOT NULL,
                    asset TEXT NOT NULL,
                    interval TEXT NOT NULL DEFAULT '5m',
                    observed_at TEXT NOT NULL,
                    variant TEXT NOT NULL,
                    remaining_seconds INTEGER NOT NULL,
                    seconds_since_start INTEGER NOT NULL,
                    condition_id TEXT NOT NULL,
                    selected_outcome TEXT NOT NULL,
                    selected_token_id TEXT NOT NULL,
                    spot TEXT NOT NULL,
                    start_spot TEXT NOT NULL,
                    move_open_bps TEXT NOT NULL,
                    predicted_spot TEXT,
                    predicted_move_open_bps TEXT,
                    prediction_basis_bps TEXT,
                    prediction_basis_pairs INTEGER,
                    prediction_lead_seconds TEXT,
                    move_3m_bps TEXT NOT NULL,
                    selected_bid TEXT NOT NULL,
                    selected_ask TEXT NOT NULL,
                    selected_spread TEXT NOT NULL,
                    selected_depth TEXT NOT NULL,
                    opposite_bid TEXT NOT NULL,
                    opposite_ask TEXT NOT NULL,
                    opposite_spread TEXT NOT NULL,
                    opposite_depth TEXT NOT NULL,
                    up_bid TEXT NOT NULL,
                    up_ask TEXT NOT NULL,
                    up_depth TEXT NOT NULL,
                    down_bid TEXT NOT NULL,
                    down_ask TEXT NOT NULL,
                    down_depth TEXT NOT NULL,
                    price_sum TEXT NOT NULL,
                    depth_ratio TEXT NOT NULL,
                    source TEXT NOT NULL,
                    eligible INTEGER NOT NULL,
                    can_enter INTEGER NOT NULL,
                    model_up_probability TEXT,
                    model_down_probability TEXT,
                    model_base_up_probability TEXT,
                    model_empirical_up_probability TEXT,
                    model_sample_count INTEGER,
                    model_scope TEXT,
                    decision TEXT NOT NULL,
                    order_status TEXT NOT NULL,
                    label_outcome TEXT,
                    label_selected_win INTEGER,
                    label_pnl_at_ask TEXT,
                    labeled_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_ml_samples_unlabeled
                    ON ml_samples(label_outcome, epoch, asset);
                CREATE INDEX IF NOT EXISTS idx_ml_samples_asset_epoch
                    ON ml_samples(asset, epoch, observed_at);
                CREATE INDEX IF NOT EXISTS idx_ml_samples_simulation
                    ON ml_samples(eligible, label_outcome, epoch, asset, interval, variant, selected_outcome);
                CREATE TABLE IF NOT EXISTS execution_attempts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    source TEXT NOT NULL,
                    epoch INTEGER NOT NULL,
                    asset TEXT NOT NULL,
                    interval TEXT NOT NULL DEFAULT '5m',
                    outcome TEXT NOT NULL,
                    token_id TEXT NOT NULL,
                    variant TEXT NOT NULL,
                    order_type TEXT NOT NULL,
                    limit_price TEXT NOT NULL,
                    shares TEXT NOT NULL,
                    notional_usdc TEXT NOT NULL,
                    accepted INTEGER NOT NULL,
                    message TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_execution_attempts_created
                    ON execution_attempts(created_at);
                CREATE TABLE IF NOT EXISTS adaptive_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    event TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_adaptive_events_created
                    ON adaptive_events(created_at);
                CREATE TABLE IF NOT EXISTS bot_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS auto_redemptions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    checked_at TEXT NOT NULL,
                    slug TEXT NOT NULL,
                    condition_id TEXT NOT NULL,
                    token_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    winner TEXT NOT NULL,
                    size TEXT NOT NULL,
                    status TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    tx_hash TEXT,
                    UNIQUE(slug, token_id, status)
                );
                CREATE INDEX IF NOT EXISTS idx_auto_redemptions_checked
                    ON auto_redemptions(checked_at);
                CREATE TABLE IF NOT EXISTS strategy_reviews (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at TEXT NOT NULL,
                    ended_at TEXT NOT NULL,
                    window_minutes INTEGER NOT NULL,
                    summary_json TEXT NOT NULL,
                    recommendation_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_strategy_reviews_ended
                    ON strategy_reviews(ended_at);
                CREATE TABLE IF NOT EXISTS lead_calibrations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    calibrated_at TEXT NOT NULL,
                    asset TEXT NOT NULL,
                    lookback_seconds INTEGER NOT NULL,
                    coverage_seconds TEXT NOT NULL DEFAULT '0',
                    lead_seconds TEXT NOT NULL,
                    basis_bps TEXT NOT NULL,
                    basis_mad_bps TEXT NOT NULL,
                    basis_p90_abs_bps TEXT NOT NULL,
                    sample_count INTEGER NOT NULL,
                    score TEXT NOT NULL,
                    candidate_json TEXT NOT NULL,
                    accepted INTEGER NOT NULL,
                    note TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_lead_calibrations_asset_time
                    ON lead_calibrations(asset, calibrated_at);
                """
            )
            table_sql = db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='adaptive_trades'"
            ).fetchone()
            if table_sql and "UNIQUE(epoch, token_id)" in str(table_sql[0]):
                db.executescript(
                    """
                    ALTER TABLE adaptive_trades RENAME TO adaptive_trades_legacy_unique;
                    CREATE TABLE adaptive_trades (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        epoch INTEGER NOT NULL,
                        asset TEXT NOT NULL,
                        interval TEXT NOT NULL DEFAULT '5m',
                        condition_id TEXT NOT NULL,
                        token_id TEXT NOT NULL,
                        outcome TEXT NOT NULL,
                        variant TEXT NOT NULL,
                        price TEXT NOT NULL,
                        shares TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        settled INTEGER NOT NULL DEFAULT 0,
                        pnl TEXT
                    );
                    INSERT INTO adaptive_trades(
                        id, epoch, asset, interval, condition_id, token_id, outcome, variant,
                        price, shares, created_at, settled, pnl
                    )
                    SELECT id, epoch, asset, '5m', condition_id, token_id, outcome, variant,
                           price, shares, created_at, settled, pnl
                    FROM adaptive_trades_legacy_unique;
                    DROP TABLE adaptive_trades_legacy_unique;
                    """
                )
            for statement in (
                "ALTER TABLE adaptive_trades ADD COLUMN interval TEXT NOT NULL DEFAULT '5m'",
                "ALTER TABLE ml_samples ADD COLUMN interval TEXT NOT NULL DEFAULT '5m'",
                "ALTER TABLE execution_attempts ADD COLUMN interval TEXT NOT NULL DEFAULT '5m'",
                "ALTER TABLE execution_attempts ADD COLUMN order_id TEXT",
                "ALTER TABLE execution_attempts ADD COLUMN filled_price TEXT",
                "ALTER TABLE execution_attempts ADD COLUMN filled_shares TEXT",
                "ALTER TABLE execution_attempts ADD COLUMN filled_usdc TEXT",
                "ALTER TABLE execution_attempts ADD COLUMN tx_hash TEXT",
                "ALTER TABLE ml_samples ADD COLUMN model_up_probability TEXT",
                "ALTER TABLE ml_samples ADD COLUMN model_down_probability TEXT",
                "ALTER TABLE ml_samples ADD COLUMN model_base_up_probability TEXT",
                "ALTER TABLE ml_samples ADD COLUMN model_empirical_up_probability TEXT",
                "ALTER TABLE ml_samples ADD COLUMN model_sample_count INTEGER",
                "ALTER TABLE ml_samples ADD COLUMN model_scope TEXT",
                "ALTER TABLE ml_samples ADD COLUMN predicted_spot TEXT",
                "ALTER TABLE ml_samples ADD COLUMN predicted_move_open_bps TEXT",
                "ALTER TABLE ml_samples ADD COLUMN prediction_basis_bps TEXT",
                "ALTER TABLE ml_samples ADD COLUMN prediction_basis_pairs INTEGER",
                "ALTER TABLE ml_samples ADD COLUMN prediction_lead_seconds TEXT",
                "ALTER TABLE lead_calibrations ADD COLUMN coverage_seconds TEXT NOT NULL DEFAULT '0'",
            ):
                try:
                    db.execute(statement)
                except sqlite3.OperationalError:
                    pass
            db.execute(
                """
                UPDATE adaptive_trades
                SET price = (
                        SELECT e.filled_price FROM execution_attempts e
                        WHERE e.epoch = adaptive_trades.epoch
                          AND e.asset = adaptive_trades.asset
                          AND e.interval = adaptive_trades.interval
                          AND e.token_id = adaptive_trades.token_id
                          AND e.variant = adaptive_trades.variant
                          AND e.accepted = 1 AND e.filled_price IS NOT NULL AND e.filled_price != ''
                        ORDER BY e.id DESC LIMIT 1
                    ),
                    shares = (
                        SELECT e.filled_shares FROM execution_attempts e
                        WHERE e.epoch = adaptive_trades.epoch
                          AND e.asset = adaptive_trades.asset
                          AND e.interval = adaptive_trades.interval
                          AND e.token_id = adaptive_trades.token_id
                          AND e.variant = adaptive_trades.variant
                          AND e.accepted = 1 AND e.filled_shares IS NOT NULL AND e.filled_shares != ''
                        ORDER BY e.id DESC LIMIT 1
                    )
                WHERE EXISTS (
                    SELECT 1 FROM execution_attempts e
                    WHERE e.epoch = adaptive_trades.epoch
                      AND e.asset = adaptive_trades.asset
                      AND e.interval = adaptive_trades.interval
                      AND e.token_id = adaptive_trades.token_id
                      AND e.variant = adaptive_trades.variant
                      AND e.accepted = 1 AND e.filled_price IS NOT NULL AND e.filled_price != ''
                )
                """
            )

    def _load_lead_params(self) -> None:
        params = dict(LEAD_SECONDS_BY_ASSET)
        latest: dict[str, dict[str, Any]] = {}
        try:
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT asset, calibrated_at, lead_seconds, basis_bps, basis_mad_bps,
                           basis_p90_abs_bps, sample_count, score, accepted, note
                    FROM lead_calibrations
                    WHERE accepted = 1
                    ORDER BY id DESC
                    LIMIT 64
                    """
                ).fetchall()
        except sqlite3.OperationalError:
            rows = []
        for asset, calibrated_at, lead_seconds, basis_bps, basis_mad_bps, basis_p90_abs_bps, sample_count, score, accepted, note in rows:
            key = str(asset).lower()
            if key in params and key not in latest:
                value = number(lead_seconds)
                if value > 0:
                    params[key] = value
                    latest[key] = {
                        "asset": key.upper(),
                        "calibrated_at": str(calibrated_at),
                        "lead_seconds": decimal_text(value),
                        "basis_bps": decimal_text(number(basis_bps)),
                        "basis_mad_bps": decimal_text(number(basis_mad_bps)),
                        "basis_p90_abs_bps": decimal_text(number(basis_p90_abs_bps)),
                        "sample_count": int(sample_count or 0),
                        "score": decimal_text(number(score)),
                        "accepted": bool(accepted),
                        "note": str(note or ""),
                    }
        with self._lead_lock:
            self._lead_params = params
            self._lead_status["params"] = {asset: decimal_text(value) for asset, value in params.items()}
            self._lead_status["latest"] = latest

    def _lead_seconds_for_asset(self, asset: str) -> Decimal:
        with self._lead_lock:
            return self._lead_params.get(asset.lower(), LEAD_SECONDS_BY_ASSET.get(asset.lower(), Decimal("1")))

    def _lead_calibration_summary(self) -> dict[str, Any]:
        with self._lead_lock:
            return copy.deepcopy(self._lead_status)

    @staticmethod
    def _lead_candidate_payload(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        payload: list[dict[str, Any]] = []
        for row in candidates:
            payload.append({
                "lead_seconds": decimal_text(number(row.get("lead_seconds"))),
                "basis_bps": decimal_text(number(row.get("basis_bps"))),
                "basis_mad_bps": decimal_text(number(row.get("basis_mad_bps"))),
                "basis_p90_abs_bps": decimal_text(number(row.get("basis_p90_abs_bps"))),
                "sample_count": int(row.get("sample_count") or 0),
                "avg_pair_gap_seconds": decimal_text(number(row.get("avg_pair_gap_seconds"))),
                "score": decimal_text(number(row.get("score"))),
            })
        return payload

    def _calibrate_leads_once(self) -> None:
        calibrated_at = datetime.now(timezone.utc).isoformat()
        rows: list[tuple[Any, ...]] = []
        accepted_params: dict[str, Decimal] = {}
        latest: dict[str, dict[str, Any]] = {}
        for asset in ADAPTIVE_ASSETS:
            result = self._prices.calibrate_lead_seconds(
                asset,
                candidates=LEAD_CALIBRATION_CANDIDATES,
                prior_lead_seconds=self._lead_seconds_for_asset(asset),
                lookback_seconds=LEAD_CALIBRATION_LOOKBACK_SECONDS,
                max_pair_gap=LEAD_BASIS_MAX_PAIR_GAP_SECONDS,
                min_pairs=LEAD_CALIBRATION_MIN_PAIRS,
            )
            if result is None:
                note = "insufficient_pairs"
                current = self._lead_seconds_for_asset(asset)
                rows.append((
                    calibrated_at, asset.upper(), LEAD_CALIBRATION_LOOKBACK_SECONDS, "0", decimal_text(current),
                    "0", "0", "0", 0, "0", "[]", 0, note,
                ))
                latest[asset] = {
                    "asset": asset.upper(),
                    "calibrated_at": calibrated_at,
                    "lead_seconds": decimal_text(current),
                    "accepted": False,
                    "note": note,
                    "sample_count": 0,
                }
                continue
            lead_seconds = number(result["lead_seconds"])
            basis_mad = number(result["basis_mad_bps"])
            sample_count = int(result["sample_count"])
            coverage_seconds = number(result.get("coverage_seconds"))
            accepted = (
                sample_count >= LEAD_CALIBRATION_MIN_PAIRS
                and coverage_seconds >= Decimal(LEAD_CALIBRATION_MIN_COVERAGE_SECONDS)
                and basis_mad <= LEAD_CALIBRATION_MAX_MAD_BPS
            )
            if accepted:
                note = "accepted"
            elif coverage_seconds < Decimal(LEAD_CALIBRATION_MIN_COVERAGE_SECONDS):
                note = "insufficient_coverage"
            else:
                note = "unstable_basis"
            candidates = self._lead_candidate_payload(list(result.get("candidates") or []))
            rows.append((
                calibrated_at,
                asset.upper(),
                int(result["lookback_seconds"]),
                decimal_text(coverage_seconds),
                decimal_text(lead_seconds),
                decimal_text(number(result["basis_bps"])),
                decimal_text(basis_mad),
                decimal_text(number(result["basis_p90_abs_bps"])),
                sample_count,
                decimal_text(number(result["score"])),
                json.dumps(candidates, ensure_ascii=True),
                1 if accepted else 0,
                note,
            ))
            latest[asset] = {
                "asset": asset.upper(),
                "calibrated_at": calibrated_at,
                "lead_seconds": decimal_text(lead_seconds),
                "basis_bps": decimal_text(number(result["basis_bps"])),
                "basis_mad_bps": decimal_text(basis_mad),
                "basis_p90_abs_bps": decimal_text(number(result["basis_p90_abs_bps"])),
                "coverage_seconds": decimal_text(coverage_seconds),
                "sample_count": sample_count,
                "score": decimal_text(number(result["score"])),
                "accepted": accepted,
                "note": note,
            }
            if accepted:
                accepted_params[asset] = lead_seconds
        with self._connect() as db:
            db.executemany(
                """
                INSERT INTO lead_calibrations(
                    calibrated_at, asset, lookback_seconds, coverage_seconds, lead_seconds, basis_bps,
                    basis_mad_bps, basis_p90_abs_bps, sample_count, score,
                    candidate_json, accepted, note
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                rows,
            )
        with self._lead_lock:
            for asset, lead_seconds in accepted_params.items():
                self._lead_params[asset] = lead_seconds
            self._lead_status = {
                "running": True,
                "last_calibrated_at": calibrated_at,
                "last_error": None,
                "interval_seconds": LEAD_CALIBRATION_INTERVAL_SECONDS,
                "lookback_seconds": LEAD_CALIBRATION_LOOKBACK_SECONDS,
                "min_coverage_seconds": LEAD_CALIBRATION_MIN_COVERAGE_SECONDS,
                "params": {asset: decimal_text(value) for asset, value in self._lead_params.items()},
                "latest": latest,
            }
        accepted_summary = ", ".join(
            f"{asset.upper()}={decimal_text(value)}s" for asset, value in sorted(accepted_params.items())
        ) or "no accepted updates"
        self._log("lead_calibration", accepted_summary)

    def _start_lead_calibration_loop(self) -> None:
        if self._lead_calibration_thread is not None and self._lead_calibration_thread.is_alive():
            return
        self._lead_calibration_stop.clear()

        def worker() -> None:
            with self._lead_lock:
                self._lead_status["running"] = True
                self._lead_status["interval_seconds"] = LEAD_CALIBRATION_INTERVAL_SECONDS
                self._lead_status["lookback_seconds"] = LEAD_CALIBRATION_LOOKBACK_SECONDS
                self._lead_status["min_coverage_seconds"] = LEAD_CALIBRATION_MIN_COVERAGE_SECONDS
            self._lead_calibration_stop.wait(max(0, LEAD_CALIBRATION_FIRST_DELAY_SECONDS))
            while not self._lead_calibration_stop.is_set():
                try:
                    self._calibrate_leads_once()
                except Exception as exc:  # noqa: BLE001
                    with self._lead_lock:
                        self._lead_status["last_error"] = exception_detail(exc)
                    self._log("lead_calibration_error", exception_detail(exc))
                self._lead_calibration_stop.wait(max(60, LEAD_CALIBRATION_INTERVAL_SECONDS))

        self._lead_calibration_thread = threading.Thread(target=worker, name="lead-calibration", daemon=True)
        self._lead_calibration_thread.start()

    def _backfill_manual_trade_ledger(self) -> None:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT e.epoch, e.asset, e.interval, e.token_id, e.outcome,
                       COALESCE(NULLIF(e.filled_price, ''), e.limit_price),
                       COALESCE(NULLIF(e.filled_shares, ''), e.shares),
                       e.created_at
                FROM execution_attempts e
                WHERE e.source = 'manual' AND e.accepted = 1
                  AND NOT EXISTS (
                      SELECT 1 FROM adaptive_trades t
                      WHERE t.epoch = e.epoch AND t.token_id = e.token_id AND t.variant = 'manual' AND t.created_at = e.created_at
                  )
                """
            ).fetchall()
            for epoch, raw_asset, raw_interval, token_id, outcome, price, shares, created_at in rows:
                match = re.match(r"([A-Za-z]+)(?:[-\s]((?:5|15)m))?", str(raw_asset or ""), re.IGNORECASE)
                asset = (match.group(1) if match else str(raw_asset or "MANUAL")).upper()[:8]
                interval = (match.group(2).lower() if match and match.group(2) else str(raw_interval or "5m").lower())
                db.execute(
                    """
                    INSERT INTO adaptive_trades(epoch, asset, interval, condition_id, token_id, outcome, variant, price, shares, created_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?)
                    """,
                    (int(epoch), asset, interval, "", str(token_id), str(outcome or "-"), "manual", decimal_text(number(price)), decimal_text(number(shares)), str(created_at)),
                )
            filled_rows = db.execute(
                """
                SELECT e.epoch, e.asset, e.interval, e.token_id, e.filled_price, e.filled_shares, e.created_at
                FROM execution_attempts e
                WHERE e.source = 'manual' AND e.accepted = 1
                  AND e.filled_price IS NOT NULL AND e.filled_price != ''
                  AND e.filled_shares IS NOT NULL AND e.filled_shares != ''
                """
            ).fetchall()
            for epoch, raw_asset, raw_interval, token_id, filled_price, filled_shares, created_at in filled_rows:
                match = re.match(r"([A-Za-z]+)(?:[-\s]((?:5|15)m))?", str(raw_asset or ""), re.IGNORECASE)
                asset = (match.group(1) if match else str(raw_asset or "MANUAL")).upper()[:8]
                interval = (match.group(2).lower() if match and match.group(2) else str(raw_interval or "5m").lower())
                db.execute(
                    """
                    UPDATE adaptive_trades
                    SET price = ?, shares = ?
                    WHERE epoch = ? AND asset = ? AND interval = ? AND token_id = ? AND variant = 'manual' AND created_at = ?
                    """,
                    (decimal_text(number(filled_price)), decimal_text(number(filled_shares)), int(epoch), asset, interval, str(token_id), str(created_at)),
                )

    def _log(self, event: str, detail: str) -> None:
        row = {"time": datetime.now(timezone.utc).isoformat(), "event": event, "detail": detail[:260]}
        try:
            with self._connect() as db:
                db.execute(
                    "INSERT INTO adaptive_events(created_at, event, detail) VALUES(?,?,?)",
                    (row["time"], row["event"], row["detail"]),
                )
        except Exception:  # noqa: BLE001
            pass
        with self._lock:
            self.events = [row, *self.events][:300]
        audit(f"adaptive_{event}", detail)

    def _event_history(self, limit: int = 300) -> list[dict[str, str]]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT created_at, event, detail FROM adaptive_events ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [{"time": str(created_at), "event": str(event), "detail": str(detail)} for created_at, event, detail in rows]

    def _save_run_state(self) -> None:
        payload = {
            "running": self.running,
            "notional": decimal_text(self.notional),
            "duration_seconds": self.duration_seconds,
            "stop_at": self.stop_at,
            "session_started_at": self.session_started_at,
            "saved_at": datetime.now(timezone.utc).isoformat(),
        }
        with self._connect() as db:
            db.execute(
                "INSERT OR REPLACE INTO bot_state(key, value) VALUES('adaptive_run', ?)",
                (json.dumps(payload),),
            )

    def _clear_run_state(self) -> None:
        with self._connect() as db:
            db.execute("DELETE FROM bot_state WHERE key = 'adaptive_run'")

    def _restore_run_state(self) -> None:
        try:
            with self._connect() as db:
                row = db.execute("SELECT value FROM bot_state WHERE key = 'adaptive_run'").fetchone()
            if row is None:
                return
            payload = json.loads(str(row[0]))
            stop_at = float(payload.get("stop_at") or 0)
            if not payload.get("running") or stop_at <= time.time() or not armed():
                self._clear_run_state()
                return
            client()
            check_geoblock()
            self.notional = min(number(payload.get("notional")), ADAPTIVE_MAX_NOTIONAL)
            if self.notional <= 0:
                self.notional = ADAPTIVE_DEFAULT_NOTIONAL
            self.duration_seconds = max(0, int(number(payload.get("duration_seconds"))))
            self.stop_at = stop_at
            self.session_started_at = float(payload.get("session_started_at") or time.time())
            self._next_epoch = 0
            self._stop.clear()
            self.running = True
            self._thread = threading.Thread(target=self._loop, name="binance-target-5m-bot", daemon=True)
            self._thread.start()
            self._log("restored", "adaptive monitor restored after bridge restart")
        except Exception as exc:  # noqa: BLE001
            self.last_error = str(exc)

    def _session_pnl(self) -> Decimal:
        if self.session_started_at is None:
            return Decimal("0")
        with self._connect() as db:
            row = db.execute(
                "SELECT COALESCE(SUM(CAST(pnl AS REAL)), 0) FROM adaptive_trades WHERE settled = 1 AND created_at >= ?",
                (datetime.fromtimestamp(self.session_started_at, timezone.utc).isoformat(),),
            ).fetchone()
        return Decimal(str(row[0] if row else 0))

    def _real_pnl_curve_24h(self) -> dict[str, Any]:
        now = datetime.now(timezone.utc)
        cutoff = datetime.fromtimestamp(time.time() - 86400, timezone.utc)
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT created_at, asset, outcome, price, shares, pnl
                FROM adaptive_trades
                WHERE settled = 1
                  AND pnl IS NOT NULL
                  AND created_at >= ?
                ORDER BY created_at ASC, id ASC
                """,
                (cutoff.isoformat(),),
            ).fetchall()
        cumulative = Decimal("0")
        wins = 0
        losses = 0
        points = [{
            "time": cutoff.isoformat(),
            "pnl": "0",
            "asset": "",
            "outcome": "",
            "trade_pnl": "0",
        }]
        for created_at, asset, outcome, price, shares, pnl in rows:
            trade_pnl = number(pnl)
            cumulative += trade_pnl
            wins += 1 if trade_pnl > 0 else 0
            losses += 1 if trade_pnl < 0 else 0
            points.append({
                "time": str(created_at),
                "pnl": decimal_text(cumulative),
                "asset": str(asset or ""),
                "outcome": str(outcome or ""),
                "price": decimal_text(number(price)),
                "shares": decimal_text(number(shares)),
                "trade_pnl": decimal_text(trade_pnl),
            })
        if not points or points[-1]["time"] != now.isoformat():
            points.append({
                "time": now.isoformat(),
                "pnl": decimal_text(cumulative),
                "asset": "",
                "outcome": "",
                "trade_pnl": "0",
            })
        return {
            "window_hours": 24,
            "started_at": cutoff.isoformat(),
            "ended_at": now.isoformat(),
            "total_pnl": decimal_text(cumulative),
            "trade_count": len(rows),
            "wins": wins,
            "losses": losses,
            "points": points,
        }

    def _ml_summary(self) -> dict[str, Any]:
        with self._connect() as db:
            sample_count = db.execute("SELECT COUNT(*) FROM ml_samples").fetchone()[0]
            labeled_count = db.execute("SELECT COUNT(*) FROM ml_samples WHERE label_outcome IS NOT NULL").fetchone()[0]
            recent_count = db.execute(
                "SELECT COUNT(*) FROM ml_samples WHERE observed_at >= ?",
                (datetime.fromtimestamp(time.time() - 1800, timezone.utc).isoformat(),),
            ).fetchone()[0]
            modeled_count = db.execute("SELECT COUNT(*) FROM ml_samples WHERE model_up_probability IS NOT NULL").fetchone()[0]
            try:
                historical_count = db.execute("SELECT COUNT(*) FROM historical_probability_samples").fetchone()[0]
            except sqlite3.OperationalError:
                historical_count = 0
            attempts = db.execute("SELECT COUNT(*), COALESCE(SUM(accepted), 0) FROM execution_attempts").fetchone()
        return {
            "sample_count": int(sample_count or 0),
            "labeled_count": int(labeled_count or 0),
            "recent_30m_count": int(recent_count or 0),
            "modeled_count": int(modeled_count or 0),
            "historical_probability_count": int(historical_count or 0),
            "execution_attempt_count": int(attempts[0] or 0),
            "accepted_execution_count": int(attempts[1] or 0),
        }

    def _simulation_summary(self) -> dict[str, Any]:
        now = time.time()
        with self._simulation_cache_lock:
            cached = self._simulation_cache
            if cached and cached[1] == self.notional and now - cached[0] < 10:
                return copy.deepcopy(cached[2])
        with self._connect() as db:
            epoch_rows = db.execute(
                """
                SELECT DISTINCT epoch
                FROM execution_attempts
                WHERE source IN ('manual', 'auto', 'paper_signal')
                ORDER BY epoch DESC
                LIMIT 24
                """
            ).fetchall()
        total_cost = Decimal("0")
        total_pnl = Decimal("0")
        wins = 0
        losses = 0
        recent_rounds = []
        for (raw_epoch,) in epoch_rows:
            epoch = int(raw_epoch)
            orders = self._round_trigger_orders(epoch)
            settled_orders = [
                row for row in orders
                if row.get("result") in {"胜", "负", "平"} and row.get("pnl") not in (None, "")
            ]
            if not settled_orders:
                continue
            cost = Decimal("0")
            pnl = Decimal("0")
            round_wins = 0
            round_losses = 0
            real_signals = 0
            paper_signals = 0
            legs = []
            interval = str((settled_orders[0].get("interval") if settled_orders else "5m") or "5m")
            for row in settled_orders:
                price = number(row.get("actual_price")) if row.get("actual_price") not in (None, "") else number(row.get("price"))
                shares = number(row.get("filled_shares")) if row.get("filled_shares") not in (None, "") else number(row.get("shares"))
                row_cost = price * shares if price > 0 and shares > 0 else Decimal("0")
                row_pnl = number(row.get("pnl"))
                cost += row_cost
                pnl += row_pnl
                won = row.get("result") == "胜"
                round_wins += 1 if won else 0
                round_losses += 1 if row.get("result") == "负" else 0
                if row.get("source") in {"manual", "auto"}:
                    real_signals += 1
                elif row.get("source") == "paper_signal":
                    paper_signals += 1
                legs.append({
                    "asset": str(row.get("asset") or ""),
                    "outcome": str(row.get("outcome") or ""),
                    "winner": str(row.get("result") or ""),
                    "source": str(row.get("source") or ""),
                    "price": decimal_text(price),
                    "shares": decimal_text(shares),
                    "pnl": decimal_text(row_pnl),
                    "observed_at": str(row.get("updated_at") or ""),
                })
            total_cost += cost
            total_pnl += pnl
            wins += round_wins
            losses += round_losses
            recent_rounds.append({
                "epoch": epoch,
                "interval": interval,
                "started_at": datetime.fromtimestamp(epoch, timezone.utc).isoformat(),
                "signals": len(settled_orders),
                "real_signals": real_signals,
                "paper_signals": paper_signals,
                "trade_mode": "real" if real_signals and not paper_signals else "mixed" if real_signals else "paper",
                "wins": round_wins,
                "losses": round_losses,
                "cost": decimal_text(cost),
                "pnl": decimal_text(pnl),
                "roi": decimal_text(pnl / cost) if cost > 0 else "0",
                "legs": legs[:8],
            })
        summary = {
            "notional_usdc": decimal_text(self.notional),
            "signals": wins + losses,
            "wins": wins,
            "losses": losses,
            "win_rate": decimal_text(Decimal(wins) / Decimal(wins + losses)) if wins + losses else "0",
            "cost": decimal_text(total_cost),
            "pnl": decimal_text(total_pnl),
            "roi": decimal_text(total_pnl / total_cost) if total_cost > 0 else "0",
            "recent_rounds": recent_rounds,
        }
        with self._simulation_cache_lock:
            self._simulation_cache = (now, self.notional, copy.deepcopy(summary))
        return summary

    def _empty_simulation_summary(self) -> dict[str, Any]:
        return {
            "notional_usdc": decimal_text(self.notional),
            "signals": 0,
            "wins": 0,
            "losses": 0,
            "win_rate": "0",
            "cost": "0",
            "pnl": "0",
            "roi": "0",
            "recent_rounds": [],
        }

    def _cached_simulation_summary(self) -> dict[str, Any]:
        now = time.time()
        with self._simulation_cache_lock:
            cached = self._simulation_cache
            if cached and cached[1] == self.notional:
                if now - cached[0] < 15:
                    return copy.deepcopy(cached[2])
                stale = copy.deepcopy(cached[2])
            else:
                stale = None
        if self._simulation_refresh_lock.acquire(blocking=False):
            def worker() -> None:
                try:
                    self._simulation_summary()
                finally:
                    self._simulation_refresh_lock.release()

            threading.Thread(target=worker, name="adaptive-simulation-cache", daemon=True).start()
        return stale if stale is not None else self._empty_simulation_summary()

    def _target_probability_model(self, asset: str, distance_bps: Decimal, remaining_seconds: int) -> dict[str, Any]:
        base_up, base_down = target_probability(distance_bps, remaining_seconds)
        distance = float(distance_bps)
        remaining = int(remaining_seconds)
        distance_band = max(Decimal("1.5"), min(Decimal("10"), abs(distance_bps) * Decimal("0.35")))
        time_band = max(15, min(75, int(max(1, remaining) * 0.25)))
        cache_key = (
            asset.upper(),
            int((distance / float(distance_band or Decimal("1"))) * 10),
            int(remaining / max(1, time_band)),
        )
        now = time.time()
        with self._probability_cache_lock:
            cached = self._probability_cache.get(cache_key)
            if cached and now - cached[0] < 1.2:
                return copy.deepcopy(cached[1])

        def fetch(scope_asset: str | None) -> tuple[int, Decimal | None]:
            ml_clauses = [
                "label_outcome IS NOT NULL",
                "interval = '5m'",
                "ABS(CAST(move_open_bps AS REAL) - ?) <= ?",
                "ABS(remaining_seconds - ?) <= ?",
            ]
            ml_params: list[Any] = [float(distance_bps), float(distance_band), remaining, time_band]
            hist_clauses = [
                "ABS(CAST(distance_bps AS REAL) - ?) <= ?",
                "ABS(remaining_seconds - ?) <= ?",
            ]
            hist_params: list[Any] = [float(distance_bps), float(distance_band), remaining, time_band]
            if scope_asset is not None:
                ml_clauses.append("asset = ?")
                ml_params.append(scope_asset.upper())
                hist_clauses.append("asset = ?")
                hist_params.append(scope_asset.upper())
            with self._connect() as db:
                has_history = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'historical_probability_samples'"
                ).fetchone()
                selects = [
                    f"""
                    SELECT CASE WHEN UPPER(label_outcome) = 'UP' THEN 1.0 ELSE 0.0 END AS up_win
                    FROM ml_samples
                    WHERE {' AND '.join(ml_clauses)}
                    """
                ]
                params = [*ml_params]
                if has_history:
                    selects.append(
                        f"""
                        SELECT CASE WHEN UPPER(winner) = 'UP' THEN 1.0 ELSE 0.0 END AS up_win
                        FROM historical_probability_samples
                        WHERE {' AND '.join(hist_clauses)}
                        """
                    )
                    params.extend(hist_params)
                sql = f"SELECT COUNT(*), AVG(up_win) FROM ({' UNION ALL '.join(selects)})"
                count, avg_up = db.execute(sql, tuple(params)).fetchone()
            if not count:
                return 0, None
            return int(count), Decimal(str(avg_up))

        sample_count, empirical_up = fetch(asset)
        scope = "asset"
        if sample_count < PROBABILITY_MODEL_MIN_SAMPLES:
            sample_count, empirical_up = fetch(None)
            scope = "global" if sample_count else "prior"
        if empirical_up is None:
            up_probability = base_up
            empirical_text: str | None = None
            sample_count = 0
        else:
            sample_weight = min(
                PROBABILITY_MODEL_MAX_EMPIRICAL_WEIGHT,
                Decimal(sample_count) / (Decimal(sample_count) + PROBABILITY_MODEL_PRIOR_WEIGHT),
            )
            up_probability = (base_up * (Decimal("1") - sample_weight)) + (empirical_up * sample_weight)
            empirical_text = decimal_text(empirical_up)
        up_probability = max(Decimal("0.05"), min(Decimal("0.95"), up_probability))
        result = {
            "up_probability": up_probability,
            "down_probability": Decimal("1") - up_probability,
            "base_up_probability": base_up,
            "base_down_probability": base_down,
            "empirical_up_probability": empirical_text,
            "sample_count": sample_count,
            "scope": scope,
            "distance_band_bps": decimal_text(distance_band),
            "time_band_seconds": time_band,
        }
        with self._probability_cache_lock:
            self._probability_cache[cache_key] = (now, copy.deepcopy(result))
            self._probability_cache = {
                key: value for key, value in self._probability_cache.items()
                if now - value[0] < 60
            }
        return result

    def _settled_winner(self, asset: Any, interval: Any, epoch: Any, allow_fetch: bool = True, isolated: bool = False) -> str | None:
        raw_asset = str(asset or "").strip().casefold()
        asset_slug = re.split(r"[-\s]", raw_asset)[0]
        interval_slug = str(interval or "5m").strip().casefold()
        duration = {**ADAPTIVE_INTERVALS, **dict(REPLICA_INTERVALS)}.get(interval_slug, 300)
        market_epoch = int(number(epoch))
        if not asset_slug or market_epoch <= 0:
            return None
        if time.time() < market_epoch + duration + 3:
            return None
        key = (asset_slug, interval_slug, market_epoch)
        cached = self._winner_cache.get(key)
        if cached and (cached[1] is not None or time.time() - cached[0] < 8):
            return cached[1]
        if not allow_fetch:
            return None
        try:
            slug = f"{asset_slug}-updown-{interval_slug}-{market_epoch}"
            response = gamma_get(
                f"{GAMMA_API}/markets/slug/{slug}",
                timeout=GAMMA_BACKGROUND_TIMEOUT if isolated else 4,
                isolated=isolated,
            )
            response.raise_for_status()
            raw = response.json()
            outcomes = _json_list(raw.get("outcomes")) if isinstance(raw, dict) else []
            prices = _json_list(raw.get("outcomePrices")) if isinstance(raw, dict) else []
            price_by_outcome = {str(outcome).upper(): number(price) for outcome, price in zip(outcomes, prices, strict=False)}
            winner = self._winner_from_prices(price_by_outcome)
            self._winner_cache[key] = (time.time(), winner)
            return winner
        except Exception:  # noqa: BLE001
            self._winner_cache[key] = (time.time(), None)
            return None

    def _refresh_settled_trades_for_keys(self, keys: list[tuple[str, str, int]]) -> None:
        refreshed = 0
        for asset, interval, epoch in keys:
            winner = self._settled_winner(asset, interval, epoch, allow_fetch=True, isolated=True)
            if not winner:
                continue
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT token_id, outcome, variant, price, shares, created_at
                    FROM adaptive_trades
                    WHERE settled = 0
                      AND epoch = ?
                      AND lower(interval) = ?
                      AND upper(asset) = ?
                    """,
                    (int(epoch), interval.casefold(), asset.upper()),
                ).fetchall()
                settled_at = datetime.now(timezone.utc).isoformat()
                for token_id, outcome, variant, price, shares, created_at in rows:
                    trade_price = number(price)
                    trade_shares = number(shares)
                    result = Decimal("1") if str(outcome or "").upper() == winner else Decimal("0")
                    pnl = trade_shares * (result - trade_price)
                    db.execute(
                        """
                        UPDATE adaptive_trades
                        SET settled = 1, pnl = ?
                        WHERE settled = 0
                          AND epoch = ?
                          AND lower(interval) = ?
                          AND token_id = ?
                          AND variant = ?
                          AND created_at = ?
                        """,
                        (decimal_text(pnl), int(epoch), interval.casefold(), str(token_id), str(variant), str(created_at)),
                    )
                    refreshed += 1
                    for trade in self.active:
                        if (
                            trade.epoch == int(epoch)
                            and trade.interval.casefold() == interval.casefold()
                            and trade.token_id == str(token_id)
                            and trade.variant == str(variant)
                            and trade.created_at == str(created_at)
                        ):
                            trade.settled = True
                            trade.pnl = pnl
                if rows:
                    db.execute(
                        "UPDATE rounds SET status = 'settled', settled_at = ?, note = ? WHERE epoch = ?",
                        (settled_at, f"official result {winner}; refreshed from previous-order worker", int(epoch)),
                    )
        if refreshed:
            self.active = [trade for trade in self.active if not trade.settled]
            self._log("settlement_prefetch", f"refreshed {refreshed} previous-order trade result(s) in isolated worker")

    def _prefetch_settled_winners_async(self, keys: set[tuple[str, str, int]]) -> None:
        now = time.time()
        fetch_keys: list[tuple[str, str, int]] = []
        with self._winner_prefetch_lock:
            for asset, interval, epoch in keys:
                if not asset or epoch <= 0:
                    continue
                cache_key = (asset.casefold(), interval.casefold(), int(epoch))
                cached = self._winner_cache.get(cache_key)
                if cached and cached[1] is not None:
                    continue
                last_seen = self._winner_prefetch_seen.get(cache_key, 0)
                if now - last_seen < 5:
                    continue
                self._winner_prefetch_seen[cache_key] = now
                fetch_keys.append(cache_key)
            self._winner_prefetch_seen = {
                key: seen_at for key, seen_at in self._winner_prefetch_seen.items()
                if now - seen_at < 600
            }
        if not fetch_keys:
            return

        def worker() -> None:
            self._refresh_settled_trades_for_keys(fetch_keys[:12])

        threading.Thread(target=worker, name="adaptive-winner-prefetch", daemon=True).start()

    @staticmethod
    def _winner_from_prices(price_by_outcome: dict[str, Decimal]) -> str | None:
        if not price_by_outcome:
            return None
        exact = [outcome for outcome, price in price_by_outcome.items() if price == Decimal("1")]
        if len(exact) == 1:
            return exact[0]
        return None

    def _settled_order_status(
        self,
        asset: Any,
        interval: Any,
        epoch: Any,
        outcome: Any,
        filled_price: Any,
        filled_shares: Any,
        filled_usdc: Any,
        limit_price: Any,
        requested_shares: Any,
        allow_fetch: bool = True,
    ) -> str | None:
        winner = self._settled_winner(asset, interval, epoch, allow_fetch=allow_fetch)
        if winner is None:
            return None
        price = number(filled_price) if filled_price not in (None, "") else number(limit_price)
        shares = number(filled_shares) if filled_shares not in (None, "") else number(requested_shares)
        if price <= 0 or shares <= 0:
            return None
        stake = number(filled_usdc)
        if stake <= 0:
            stake = shares * price
        won = str(outcome or "").upper() == winner
        pnl = shares * (Decimal("1") - price) if won else -stake
        if pnl > 0:
            return f"已结算盈利 +${pnl:.2f}"
        if pnl < 0:
            return f"已结算亏损 -${abs(pnl):.2f}"
        return "已结算打平 $0.00"

    def _manual_order_history(self, limit: int = 30) -> list[dict[str, str]]:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT created_at, source, epoch, asset, interval, outcome, token_id, variant, limit_price, shares,
                       filled_price, filled_shares, filled_usdc, accepted, message
                FROM execution_attempts
                WHERE source IN ('manual', 'auto', 'paper_signal')
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            settled_rows = db.execute(
                "SELECT epoch, token_id, variant, created_at, pnl FROM adaptive_trades WHERE settled = 1"
            ).fetchall()
        settled_by_trade = {
            (int(epoch), str(token_id), str(variant), str(created_at)): number(pnl)
            for epoch, token_id, variant, created_at, pnl in settled_rows
        }
        history: list[dict[str, str]] = []
        for created_at, source, epoch, asset, interval, outcome, token_id, variant, limit_price, shares, filled_price, filled_shares, filled_usdc, accepted, message in rows:
            text = str(message or "")
            ui_match = re.search(r"(?:^|;)ui_ask=([^;]*)", text)
            book_match = re.search(r"(?:^|;)(?:book_ask|current_ask)=([^;]*)", text)
            source_key = str(source)
            if source_key == "auto":
                source_label = "自动"
                decision_label = "自动下单"
            elif source_key == "paper_signal":
                source_label = "纸面"
                decision_label = "纸面信号"
            elif source_key == "live_signal":
                source_label = "实盘"
                decision_label = "实盘信号"
            else:
                source_label = "手动"
                decision_label = "手动下单"
            filled_qty = number(filled_shares) if filled_shares not in (None, "") else Decimal("0")
            requested_qty = number(shares)
            if source_key in {"paper_signal", "live_signal"}:
                status = f"{decision_label}通过"
            elif int(accepted or 0):
                if filled_qty > 0 and (requested_qty <= 0 or filled_qty >= requested_qty):
                    status = f"{source_label}已成交"
                elif filled_qty > 0:
                    status = f"{source_label}部分成交"
                else:
                    status = f"{source_label}已提交 · 等待成交回填"
            else:
                status = f"{source_label}未成交" if "not filled" in text.casefold() else f"{source_label}失败"
            if int(accepted or 0) and filled_qty > 0:
                pnl = settled_by_trade.get((int(epoch), str(token_id), str(variant), str(created_at)))
                if pnl is not None:
                    status = f"已结算盈利 +${pnl:.2f}" if pnl > 0 else f"已结算亏损 -${abs(pnl):.2f}" if pnl < 0 else "已结算打平 $0.00"
                else:
                    settled_status = self._settled_order_status(asset, interval, epoch, outcome, filled_price, filled_shares, filled_usdc, limit_price, shares, allow_fetch=False)
                    if settled_status:
                        status = settled_status
            elif source_key == "paper_signal":
                local_status = self._paper_local_status(
                    asset=asset,
                    interval=interval,
                    epoch=epoch,
                    outcome=outcome,
                    price=number(limit_price),
                    shares=number(shares),
                    source_label=source_label,
                )
                if local_status is not None:
                    _result, status, _pnl, _observed_at = local_status
            actual = str(filled_price or "")
            asset_label = str(asset or "-")
            if str(interval or "").casefold() not in asset_label.casefold():
                asset_label = f"{asset_label} {interval}"
            history.append({
                "asset": asset_label,
                "outcome": str(outcome or "-"),
                "price": str(limit_price or "-"),
                "ui_price": ui_match.group(1) if ui_match and ui_match.group(1) else "",
                "book_price": book_match.group(1) if book_match and book_match.group(1) else "",
                "actual_price": actual,
                "filled_shares": str(filled_shares or ""),
                "decision": decision_label,
                "status": status,
                "updated_at": str(created_at),
            })
        return history

    def _signal_label_for_attempt(
        self,
        labels: list[tuple[Any, ...]],
        *,
        asset: str,
        interval: str,
        outcome: str,
        token_id: str,
        created_at: str,
    ) -> tuple[str, str, Decimal] | None:
        try:
            created_ts = datetime.fromisoformat(created_at).timestamp()
        except ValueError:
            created_ts = 0.0
        matches = []
        for label_asset, label_interval, selected_outcome, selected_token_id, label_outcome, label_selected_win, label_pnl, observed_at in labels:
            if str(label_asset).upper() != asset.upper() or str(label_interval).lower() != interval.lower():
                continue
            if str(selected_outcome).upper() != outcome.upper() or str(selected_token_id) != str(token_id):
                continue
            try:
                observed_ts = datetime.fromisoformat(str(observed_at)).timestamp()
            except ValueError:
                observed_ts = 0.0
            matches.append((abs(observed_ts - created_ts), str(label_outcome or ""), int(label_selected_win or 0), number(label_pnl)))
        if not matches:
            return None
        _distance, label_outcome, selected_win, pnl = sorted(matches, key=lambda item: item[0])[0]
        result = "胜" if selected_win == 1 else "负"
        return result, label_outcome.upper(), pnl

    def _local_winner_from_observations(self, asset: Any, interval: Any, epoch: Any) -> tuple[str, Decimal, Decimal, str] | None:
        asset_slug = re.split(r"[-\s]", str(asset or "").strip().casefold())[0]
        interval_slug = str(interval or "5m").strip().casefold()
        market_epoch = int(number(epoch))
        duration = {**ADAPTIVE_INTERVALS, **dict(REPLICA_INTERVALS)}.get(interval_slug, 300)
        if not asset_slug or market_epoch <= 0 or time.time() < market_epoch + duration + 3:
            return None
        chainlink_open = self._prices.first_at_or_after("chainlink", asset_slug, market_epoch, max_lag=4)
        chainlink_close = self._prices.at_or_before("chainlink", asset_slug, market_epoch + duration + 2, max_gap=10)
        if chainlink_open is not None and chainlink_close is not None and chainlink_open[1] > 0 and chainlink_close[1] > 0:
            return (
                "UP" if chainlink_close[1] >= chainlink_open[1] else "DOWN",
                chainlink_close[1],
                chainlink_open[1],
                datetime.fromtimestamp(chainlink_close[0], timezone.utc).isoformat(),
            )
        market_key = f"{asset_slug}-{interval_slug}"
        try:
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT observed_at, payload_json
                    FROM observations
                    WHERE epoch = ?
                    ORDER BY id DESC
                    LIMIT 80
                    """,
                    (market_epoch,),
                ).fetchall()
            for observed_at, payload_json in rows:
                try:
                    payload = json.loads(str(payload_json))
                except (TypeError, json.JSONDecodeError):
                    continue
                market = (payload.get("markets") or {}).get(market_key) if isinstance(payload, dict) else None
                if not isinstance(market, dict) or market.get("price_ready") is False:
                    continue
                if market.get("settlement_source") != "chainlink":
                    continue
                remaining = int(number(market.get("remaining")))
                if remaining > 8:
                    continue
                spot = number(market.get("settlement_spot"))
                start_spot = number(market.get("settlement_start_spot"))
                if spot <= 0 or start_spot <= 0:
                    continue
                return ("UP" if spot >= start_spot else "DOWN", spot, start_spot, str(observed_at))
        except Exception:  # noqa: BLE001
            return None
        return None

    def _paper_local_status(
        self,
        *,
        asset: Any,
        interval: Any,
        epoch: Any,
        outcome: Any,
        price: Decimal,
        shares: Decimal,
        source_label: str,
    ) -> tuple[str, str, Decimal, str] | None:
        local = self._local_winner_from_observations(asset, interval, epoch)
        if local is None or price <= 0 or shares <= 0:
            return None
        winner, spot, start_spot, observed_at = local
        result = "胜" if str(outcome or "").upper() == winner else "负"
        unit_pnl = (Decimal("1") - price) if result == "胜" else -price
        row_pnl = unit_pnl * shares
        status = (
            f"{source_label}{result} · 本地估算 {winner} "
            f"({decimal_text(start_spot)}→{decimal_text(spot)})"
        )
        if unit_pnl != 0:
            status = f"{status} · {'+' if unit_pnl > 0 else ''}{unit_pnl:.2f}/份"
        return result, status, row_pnl, observed_at

    def _round_trigger_orders(self, epoch: int) -> list[dict[str, Any]]:
        with self._connect() as db:
            attempts = db.execute(
                """
                SELECT created_at, source, epoch, asset, interval, outcome, token_id, variant, limit_price, shares,
                       filled_price, filled_shares, filled_usdc, accepted, message
                FROM execution_attempts
                WHERE epoch = ? AND source IN ('manual', 'auto', 'paper_signal')
                ORDER BY id ASC
                """,
                (epoch,),
            ).fetchall()
            labels = db.execute(
                """
                SELECT asset, interval, selected_outcome, selected_token_id, label_outcome,
                       label_selected_win, label_pnl_at_ask, observed_at
                FROM ml_samples
                WHERE epoch = ? AND label_outcome IS NOT NULL
                """,
                (epoch,),
            ).fetchall()
            settled_rows = db.execute(
                "SELECT epoch, token_id, variant, created_at, pnl FROM adaptive_trades WHERE epoch = ? AND settled = 1",
                (epoch,),
            ).fetchall()
        winner_keys = {
            (re.split(r"[-\s]", str(asset or "").strip().casefold())[0], str(interval or "5m").strip().casefold(), int(row_epoch))
            for _created_at, source, row_epoch, asset, interval, _outcome, _token_id, _variant, _limit_price, _shares, _filled_price, _filled_shares, _filled_usdc, accepted, _message in attempts
            if (str(source) == "paper_signal" or int(accepted or 0) == 1)
            and int(row_epoch) < int(time.time()) // 300 * 300
        }
        self._prefetch_settled_winners_async(winner_keys)
        settled_by_trade = {
            (int(row_epoch), str(token_id), str(variant), str(created_at)): number(pnl)
            for row_epoch, token_id, variant, created_at, pnl in settled_rows
        }
        rows: list[dict[str, Any]] = []
        for created_at, source, row_epoch, asset, interval, outcome, token_id, variant, limit_price, shares, filled_price, filled_shares, filled_usdc, accepted, message in attempts:
            source_key = str(source)
            source_label = {
                "manual": "手动",
                "auto": "自动",
                "paper_signal": "纸面信号",
                "live_signal": "实盘信号",
            }.get(source_key, source_key)
            text = str(message or "")
            filled_qty = number(filled_shares) if filled_shares not in (None, "") else Decimal("0")
            requested_qty = number(shares)
            status = f"{source_label}通过" if source_key in {"paper_signal", "live_signal"} else (
                (
                    f"{source_label}已成交"
                    if filled_qty > 0 and (requested_qty <= 0 or filled_qty >= requested_qty)
                    else f"{source_label}部分成交"
                    if filled_qty > 0
                    else f"{source_label}已提交 · 等待成交回填"
                )
                if int(accepted or 0)
                else (f"{source_label}未成交" if "not filled" in text.casefold() else f"{source_label}失败")
            )
            result = ""
            row_pnl: Decimal | None = None
            pnl_source = ""
            row_shares = number(filled_shares) if filled_shares not in (None, "") else number(shares)
            row_price = number(filled_price) if filled_price not in (None, "") else number(limit_price)
            can_have_pnl = source_key in {"paper_signal", "live_signal"} or filled_qty > 0
            pnl = settled_by_trade.get((int(row_epoch), str(token_id), str(variant), str(created_at)))
            if pnl is not None:
                result = "胜" if pnl > 0 else "负" if pnl < 0 else "平"
                row_pnl = pnl
                pnl_source = "official_trade"
                status = f"{source_label}{result} · {'+' if pnl > 0 else ''}${pnl:.2f}"
            elif can_have_pnl:
                label = self._signal_label_for_attempt(
                    labels,
                    asset=str(asset),
                    interval=str(interval),
                    outcome=str(outcome),
                    token_id=str(token_id),
                    created_at=str(created_at),
                )
                if label is not None:
                    result, label_outcome, label_pnl = label
                    unit_pnl = (Decimal("1") - row_price) if result == "胜" else -row_price
                    row_pnl = unit_pnl * row_shares
                    pnl_source = "official_label"
                    status = f"{source_label}{result} · 结果 {label_outcome}"
                    if unit_pnl != 0:
                        status = f"{status} · {'+' if unit_pnl > 0 else ''}{unit_pnl:.2f}/份"
                else:
                    winner = self._settled_winner(asset, interval, row_epoch, allow_fetch=False)
                    if winner:
                        result = "胜" if str(outcome or "").upper() == winner else "负"
                        unit_pnl = (Decimal("1") - row_price) if result == "胜" else -row_price
                        row_pnl = unit_pnl * row_shares
                        pnl_source = "official_cached"
                        status = f"{source_label}{result} · 结果 {winner}"
                        if unit_pnl != 0:
                            status = f"{status} · {'+' if unit_pnl > 0 else ''}{unit_pnl:.2f}/份"
                    elif source_key == "paper_signal" and int(row_epoch) < int(time.time()) // 300 * 300:
                        local_status = self._paper_local_status(
                            asset=asset,
                            interval=interval,
                            epoch=row_epoch,
                            outcome=outcome,
                            price=row_price,
                            shares=row_shares,
                            source_label=source_label,
                        )
                        if local_status is not None:
                            result, status, row_pnl, _observed_at = local_status
                            pnl_source = "local_estimate"
                        else:
                            result = "未结算"
                            status = f"{source_label}等待本地估算"
                    elif source_key in {"manual", "auto"} and int(row_epoch) < int(time.time()) // 300 * 300:
                        result = "未结算"
                        status = f"{source_label}等待线上结算"
            ui_match = re.search(r"(?:^|;)ui_ask=([^;]*)", text)
            book_match = re.search(r"(?:^|;)(?:book_ask|current_ask)=([^;]*)", text)
            asset_label = str(asset or "-")
            if str(interval or "").casefold() not in asset_label.casefold():
                asset_label = f"{asset_label} {interval}"
            rows.append({
                "asset": asset_label,
                "outcome": str(outcome or "-").upper(),
                "price": decimal_text(number(limit_price)),
                "ui_price": ui_match.group(1) if ui_match and ui_match.group(1) else "",
                "book_price": book_match.group(1) if book_match and book_match.group(1) else decimal_text(number(limit_price)),
                "actual_price": str(filled_price or ""),
                "filled_shares": str(filled_shares or ""),
                "edge": "",
                "decision": source_label,
                "status": status,
                "result": result,
                "pnl": decimal_text(row_pnl) if row_pnl is not None else "",
                "pnl_source": pnl_source,
                "shares": decimal_text(row_shares),
                "source": source_key,
                "accepted": bool(int(accepted or 0)),
                "kind": "trigger",
                "epoch": int(row_epoch),
                "interval": str(interval or "5m"),
                "updated_at": str(created_at),
            })
        return rows

    def _order_section_summary(self, orders: list[dict[str, Any]]) -> dict[str, Any]:
        trigger_rows = [row for row in orders if row.get("kind") == "trigger"]
        trade_rows = [
            row for row in trigger_rows
            if row.get("source") == "paper_signal"
            or (
                row.get("source") in {"manual", "auto"}
                and row.get("accepted") is True
                and number(row.get("filled_shares")) > 0
            )
        ]
        wins = sum(1 for row in trade_rows if row.get("result") == "胜")
        losses = sum(1 for row in trade_rows if row.get("result") == "负")
        pending = sum(1 for row in trade_rows if row.get("result") in {"", "未结算"})
        pnl = sum((number(row.get("pnl")) for row in trade_rows if row.get("pnl") not in (None, "")), Decimal("0"))
        pnl_sources = {str(row.get("pnl_source") or "") for row in trade_rows if row.get("pnl") not in (None, "")}
        result_source = "local_estimate" if pnl_sources == {"local_estimate"} else "mixed" if "local_estimate" in pnl_sources else "online"
        return {
            "signals": len(trade_rows),
            "wins": wins,
            "losses": losses,
            "pending": pending,
            "pnl": decimal_text(pnl),
            "result_source": result_source,
        }

    def _previous_order_visible(self, row: dict[str, Any]) -> bool:
        if row.get("source") == "paper_signal":
            return True
        if row.get("source") in {"manual", "auto"}:
            return row.get("accepted") is True and number(row.get("filled_shares")) > 0
        return False

    def _round_order_sections(self, snapshot: dict[str, Any] | None) -> list[dict[str, Any]]:
        snapshot = snapshot if isinstance(snapshot, dict) else {}
        markets = snapshot.get("markets") if isinstance(snapshot.get("markets"), dict) else {}
        current_epoch = 0
        for market in markets.values():
            if isinstance(market, dict):
                current_epoch = max(current_epoch, int(number(market.get("epoch"))))
        if current_epoch <= 0:
            current_epoch = int(time.time()) // 300 * 300
        current_orders = []
        for row in snapshot.get("orders") or []:
            if not isinstance(row, dict):
                continue
            item = dict(row)
            item.setdefault("epoch", current_epoch)
            item.setdefault("interval", "5m")
            item.setdefault("result", "")
            item.setdefault("kind", "state")
            current_orders.append(item)
        previous_epoch = current_epoch - 300
        current_orders.extend(self._round_trigger_orders(current_epoch))
        previous_orders = [
            row for row in self._round_trigger_orders(previous_epoch)
            if self._previous_order_visible(row)
        ]
        return [
            {
                "key": "current",
                "title": "本轮",
                "epoch": current_epoch,
                "started_at": datetime.fromtimestamp(current_epoch, timezone.utc).isoformat(),
                "orders": current_orders,
                "summary": self._order_section_summary(current_orders),
            },
            {
                "key": "previous",
                "title": "上一轮",
                "epoch": previous_epoch,
                "started_at": datetime.fromtimestamp(previous_epoch, timezone.utc).isoformat(),
                "orders": previous_orders,
                "summary": self._order_section_summary(previous_orders),
            },
        ]

    def _snapshot_order_sections(self, snapshot: dict[str, Any] | None) -> list[dict[str, Any]]:
        snapshot = snapshot if isinstance(snapshot, dict) else {}
        markets = snapshot.get("markets") if isinstance(snapshot.get("markets"), dict) else {}
        current_epoch = 0
        for market in markets.values():
            if isinstance(market, dict):
                current_epoch = max(current_epoch, int(number(market.get("epoch"))))
        if current_epoch <= 0:
            current_epoch = int(time.time()) // 300 * 300
        current_orders = []
        for row in snapshot.get("orders") or []:
            if not isinstance(row, dict):
                continue
            item = dict(row)
            item.setdefault("epoch", current_epoch)
            item.setdefault("interval", "5m")
            item.setdefault("result", "")
            item.setdefault("kind", "state")
            current_orders.append(item)
        previous_epoch = current_epoch - 300
        return [
            {
                "key": "current",
                "title": "本轮",
                "epoch": current_epoch,
                "started_at": datetime.fromtimestamp(current_epoch, timezone.utc).isoformat(),
                "orders": current_orders,
                "summary": self._order_section_summary(current_orders),
            },
            {
                "key": "previous",
                "title": "上一轮",
                "epoch": previous_epoch,
                "started_at": datetime.fromtimestamp(previous_epoch, timezone.utc).isoformat(),
                "orders": [],
                "summary": self._order_section_summary([]),
            },
        ]

    def _current_epoch_from_snapshot(self, snapshot: dict[str, Any] | None) -> int:
        snapshot = snapshot if isinstance(snapshot, dict) else {}
        markets = snapshot.get("markets") if isinstance(snapshot.get("markets"), dict) else {}
        current_epoch = 0
        for market in markets.values():
            if isinstance(market, dict):
                current_epoch = max(current_epoch, int(number(market.get("epoch"))))
        return current_epoch if current_epoch > 0 else int(time.time()) // 300 * 300

    def _cached_order_sections(self, snapshot: dict[str, Any] | None) -> list[dict[str, Any]]:
        epoch = self._current_epoch_from_snapshot(snapshot)
        now = time.time()
        with self._order_sections_cache_lock:
            cached = self._order_sections_cache
            if cached and cached[1] == epoch and now - cached[0] < 2:
                return copy.deepcopy(cached[2])
            stale = copy.deepcopy(cached[2]) if cached and cached[1] == epoch else None
        if self._order_sections_refresh_lock.acquire(blocking=False):
            snapshot_copy = copy.deepcopy(snapshot)

            def worker() -> None:
                try:
                    sections = self._round_order_sections(snapshot_copy)
                    with self._order_sections_cache_lock:
                        self._order_sections_cache = (time.time(), epoch, copy.deepcopy(sections))
                finally:
                    self._order_sections_refresh_lock.release()

            threading.Thread(target=worker, name="adaptive-order-sections-cache", daemon=True).start()
        return stale if stale is not None else self._snapshot_order_sections(snapshot)

    def _backfill_execution_fills(self, limit: int = 80, activity_limit: int = 500) -> int:
        filled_count = 0
        fill_logs: list[str] = []
        try:
            if not armed():
                return 0
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT id, created_at, token_id, epoch, asset, interval, variant
                    FROM execution_attempts
                    WHERE accepted = 1 AND (filled_price IS NULL OR filled_price = '')
                    ORDER BY id DESC
                    LIMIT ?
                    """
                    ,
                    (limit,),
                ).fetchall()
            if not rows:
                return 0
            activity = data_get("/activity", {"user": address(), "limit": str(activity_limit)})
            activity_rows = activity if isinstance(activity, list) else []
            with self._connect() as db:
                for row_id, created_at, token_id, epoch, asset, interval, variant in rows:
                    created_ts = datetime.fromisoformat(str(created_at)).timestamp()
                    matches = [
                        item for item in activity_rows
                        if isinstance(item, dict)
                        and str(item.get("type") or "").upper() == "TRADE"
                        and str(item.get("side") or "").upper() == "BUY"
                        and str(item.get("asset") or "") == str(token_id)
                        and abs(float(number(item.get("timestamp"))) - created_ts) <= 600
                    ]
                    if not matches:
                        continue
                    match = sorted(matches, key=lambda item: abs(float(number(item.get("timestamp"))) - created_ts))[0]
                    filled_price = number(match.get("price"))
                    filled_shares = number(match.get("size"))
                    asset_match = re.match(r"([A-Za-z]+)(?:[-\s]((?:5|15)m))?", str(asset or ""), re.IGNORECASE)
                    ledger_asset = (asset_match.group(1) if asset_match else str(asset)).upper()[:8]
                    ledger_interval = (asset_match.group(2).lower() if asset_match and asset_match.group(2) else str(interval or "5m").lower())
                    db.execute(
                        """
                        UPDATE execution_attempts
                        SET filled_price = ?, filled_shares = ?, filled_usdc = ?, tx_hash = ?
                        WHERE id = ?
                        """,
                        (
                            decimal_text(filled_price),
                            decimal_text(filled_shares),
                            decimal_text(number(match.get("usdcSize"))),
                            str(match.get("transactionHash") or ""),
                            row_id,
                        ),
                    )
                    cursor = db.execute(
                        """
                        UPDATE adaptive_trades
                        SET price = ?, shares = ?
                        WHERE epoch = ? AND asset = ? AND interval = ? AND token_id = ? AND variant = ? AND created_at = ?
                        """,
                        (
                            decimal_text(filled_price),
                            decimal_text(filled_shares),
                            epoch,
                            ledger_asset,
                            ledger_interval,
                            token_id,
                            variant,
                            str(created_at),
                        ),
                    )
                    if cursor.rowcount == 0:
                        condition_id = ""
                        with self._market_cache_lock:
                            cached_market = self._market_cache.get((ledger_asset.casefold(), ledger_interval, int(epoch)))
                        if cached_market is not None:
                            condition_id = str(cached_market[1] or "")
                        db.execute(
                            """
                            INSERT INTO adaptive_trades(epoch, asset, interval, condition_id, token_id, outcome, variant, price, shares, created_at)
                            SELECT epoch, asset, interval, ?, token_id, outcome, variant, ?, ?, created_at
                            FROM execution_attempts
                            WHERE id = ?
                            """,
                            (condition_id, decimal_text(filled_price), decimal_text(filled_shares), row_id),
                        )
                    with self._lock:
                        for trade in self.active:
                            if (
                                trade.epoch == int(epoch)
                                and trade.asset == ledger_asset
                                and trade.interval == ledger_interval
                                and trade.token_id == str(token_id)
                                and trade.variant == str(variant)
                            ):
                                trade.price = filled_price
                                trade.shares = filled_shares
                    filled_count += 1
                    fill_logs.append(f"{str(asset).upper()} {token_id[-6:]} {decimal_text(filled_shares)} @ {decimal_text(filled_price)}")
        except Exception as exc:  # noqa: BLE001
            self._log("fill_backfill_wait", exception_detail(exc))
        for detail in fill_logs:
            self._log("fill_confirmed", detail)
        return filled_count

    def _maybe_backfill_execution_fills(self, min_interval: float = 4.0) -> None:
        if time.time() - self._last_fill_backfill_at < min_interval:
            return
        if not self._fill_backfill_lock.acquire(blocking=False):
            return
        self._last_fill_backfill_at = time.time()

        def worker() -> None:
            try:
                self._backfill_execution_fills()
            finally:
                self._fill_backfill_lock.release()

        threading.Thread(target=worker, name="fill-backfill", daemon=True).start()

    def _start_fill_watch_loop(self) -> None:
        def worker() -> None:
            while not self._fill_watch_stop.wait(8):
                self._backfill_execution_fills(limit=120, activity_limit=500)

        threading.Thread(target=worker, name="fill-watch-loop", daemon=True).start()

    def _watch_recent_fills(self, seconds: int = 12) -> None:
        def worker() -> None:
            deadline = time.time() + seconds
            while time.time() < deadline:
                self._backfill_execution_fills()
                with self._connect() as db:
                    missing = db.execute(
                        """
                        SELECT COUNT(*)
                        FROM execution_attempts
                        WHERE accepted = 1 AND (filled_price IS NULL OR filled_price = '')
                          AND created_at >= ?
                        """,
                        (datetime.fromtimestamp(time.time() - 120, timezone.utc).isoformat(),),
                    ).fetchone()[0]
                if int(missing or 0) == 0:
                    return
                time.sleep(1)

        threading.Thread(target=worker, name="fill-watch", daemon=True).start()


    @staticmethod
    def _official_open_from_market_raw(raw: dict[str, Any]) -> Decimal:
        event = (raw.get("events") or [{}])[0] if isinstance(raw.get("events"), list) else {}
        metadata = event.get("eventMetadata") if isinstance(event, dict) else {}
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except json.JSONDecodeError:
                metadata = {}
        if not isinstance(metadata, dict):
            metadata = {}
        for source in (metadata, raw):
            for key in ("priceToBeat", "price_to_beat", "priceToBeatValue"):
                value = number(source.get(key))
                if value > 0:
                    return value
        return Decimal("0")

    def _cache_official_open_from_market_raw(self, asset: str, epoch: int, raw: dict[str, Any]) -> Decimal:
        open_price = self._official_open_from_market_raw(raw)
        if open_price <= 0:
            return Decimal("0")
        key = (asset.casefold(), epoch)
        with self._lock:
            self._settlement_open_cache[key] = open_price
            self._settlement_open_cache = {
                cache_key: value for cache_key, value in self._settlement_open_cache.items()
                if cache_key[1] >= epoch - 900
            }
        return open_price

    def _gamma_open_for_epoch(self, asset: str, interval: str, epoch: int) -> tuple[float, Decimal] | None:
        key = (asset.casefold(), epoch)
        now = time.monotonic()
        with self._lock:
            last_fetch = self._settlement_open_fetch_seen.get(key, 0)
            if now - last_fetch < 8:
                return None
            self._settlement_open_fetch_seen[key] = now
            self._settlement_open_fetch_seen = {
                cache_key: fetched_at for cache_key, fetched_at in self._settlement_open_fetch_seen.items()
                if cache_key[1] >= epoch - 900
            }
        try:
            response = gamma_get(
                f"{GAMMA_API}/markets/slug/{asset}-updown-{interval}-{epoch}",
                timeout=GAMMA_FAST_TIMEOUT,
                isolated=True,
            )
            if response.status_code == 404:
                return None
            response.raise_for_status()
            raw = response.json()
        except Exception:  # noqa: BLE001
            return None
        if not isinstance(raw, dict):
            return None
        open_price = self._cache_official_open_from_market_raw(asset, epoch, raw)
        if open_price <= 0:
            return None
        return float(epoch), open_price

    def _settlement_open_for_epoch(self, asset: str, epoch: int, interval: str = "5m") -> tuple[float, Decimal] | None:
        chainlink_open = self._prices.first_at_or_after("chainlink", asset, epoch, max_lag=4)
        if chainlink_open is not None and chainlink_open[1] > 0:
            key = (asset.casefold(), epoch)
            with self._lock:
                self._settlement_open_cache[key] = chainlink_open[1]
                self._settlement_open_cache = {
                    cache_key: value for cache_key, value in self._settlement_open_cache.items()
                    if cache_key[1] >= epoch - 900
                }
            return chainlink_open
        key = (asset.casefold(), epoch)
        with self._lock:
            cached = self._settlement_open_cache.get(key)
        if cached is not None and cached > 0:
            return float(epoch), cached
        stored = self._stored_start_spot(asset, epoch)
        if stored is not None and stored > 0:
            with self._lock:
                self._settlement_open_cache[key] = stored
            return float(epoch), stored
        gamma_open = self._gamma_open_for_epoch(asset, interval, epoch)
        if gamma_open is not None:
            return gamma_open
        return None

    def _spot_features(self, asset: str, epoch: int, interval: str = "5m") -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal, int, Decimal, Decimal, Decimal, Decimal, Decimal, bool] | None:
        chainlink_open = self._settlement_open_for_epoch(asset, epoch, interval)
        chainlink_now = self._prices.latest("chainlink", asset, max_age=max(PRICE_STREAM_STALE_SECONDS, 12))
        binance_now = self._prices.latest("binance", asset, max_age=6)
        if binance_now is None:
            self._prices.seed_binance_recent(asset)
            binance_now = self._prices.latest("binance", asset, max_age=6)
        if binance_now is None:
            return None
        if chainlink_open is None or chainlink_open[1] <= 0:
            return None
        if chainlink_now is None or chainlink_now[1] <= 0:
            return None
        prediction = self._prices.lead_adjusted_chainlink_prediction(
            asset,
            lead_seconds=self._lead_seconds_for_asset(asset),
            window_seconds=LEAD_BASIS_WINDOW_SECONDS,
            max_pair_gap=LEAD_BASIS_MAX_PAIR_GAP_SECONDS,
            min_pairs=LEAD_BASIS_MIN_PAIRS,
        )
        predicted_spot = number(prediction.get("price")) if prediction else chainlink_now[1]
        predicted_basis_bps = number(prediction.get("basis_bps")) if prediction else Decimal("0")
        predicted_lead_seconds = number(prediction.get("lead_seconds")) if prediction else Decimal("0")
        predicted_basis_pairs = int(prediction.get("pairs") or 0) if prediction else 0
        horizons: dict[int, Decimal] = {}
        momentum_ready = True
        for seconds in (15, 60, 180):
            then = self._prices.at_or_before(
                "binance",
                asset,
                binance_now[0] - seconds,
                max_gap=20,
            )
            if then is None or then[1] <= 0:
                horizons[seconds] = Decimal("0")
                momentum_ready = False
                continue
            horizons[seconds] = (binance_now[1] / then[1] - Decimal("1")) * Decimal("10000")
        volatility = max(abs(horizons[15]), abs(horizons[60]), abs(horizons[180]))
        return (
            chainlink_now[1],
            chainlink_open[1],
            binance_now[1],
            predicted_spot,
            predicted_basis_bps,
            predicted_basis_pairs,
            predicted_lead_seconds,
            horizons[15],
            horizons[60],
            horizons[180],
            volatility,
            momentum_ready,
        )

    def _stored_start_spot(self, asset: str, epoch: int) -> Decimal | None:
        key = (asset, epoch)
        cached = self._start_spot_cache.get(key)
        if cached is not None:
            return cached
        market_key = f"{asset}-5m"
        try:
            with self._connect() as db:
                rows = db.execute(
                    """
                    SELECT payload_json
                    FROM observations
                    WHERE epoch = ?
                    ORDER BY id DESC
                    LIMIT 20
                    """,
                    (epoch,),
                ).fetchall()
            for (payload_json,) in rows:
                try:
                    payload = json.loads(str(payload_json))
                except (TypeError, json.JSONDecodeError):
                    continue
                market = (payload.get("markets") or {}).get(market_key) if isinstance(payload, dict) else None
                if not isinstance(market, dict):
                    continue
                start_spot = number(market.get("start_spot"))
                if start_spot > 0:
                    self._start_spot_cache[key] = start_spot
                    self._start_spot_cache = {
                        cache_key: value for cache_key, value in self._start_spot_cache.items()
                        if cache_key[1] >= epoch - 900
                    }
                    return start_spot
        except Exception:  # noqa: BLE001
            return None
        return None

    def _market(self, asset: str, interval: str, epoch: int, remaining: int) -> tuple[CryptoMarket, str] | None:
        cache_key = (asset, interval, epoch)
        with self._market_cache_lock:
            cached = self._market_cache.get(cache_key)
        if cached is not None:
            market, condition_id = cached
            return CryptoMarket(market.asset, remaining, market.up, market.down, market.interval), condition_id
        response = gamma_get(
            f"{GAMMA_API}/markets/slug/{asset}-updown-{interval}-{epoch}",
            timeout=GAMMA_FAST_TIMEOUT,
            isolated=True,
        )
        if response.status_code == 404:
            return None
        response.raise_for_status()
        raw = response.json()
        if not isinstance(raw, dict) or not raw.get("active") or raw.get("closed"):
            return None
        self._cache_official_open_from_market_raw(asset, epoch, raw)
        tokens = _json_list(raw.get("clobTokenIds"))
        outcomes = _json_list(raw.get("outcomes"))
        if len(tokens) != 2 or len(outcomes) != 2:
            return None
        by_outcome = {str(outcome).casefold(): str(token) for outcome, token in zip(outcomes, tokens, strict=True)}
        if "up" not in by_outcome or "down" not in by_outcome:
            return None
        up = SideQuote("UP", by_outcome["up"], Decimal("0"), Decimal("0"), Decimal("0"))
        down = SideQuote("DOWN", by_outcome["down"], Decimal("0"), Decimal("0"), Decimal("0"))
        result = CryptoMarket(asset.upper(), remaining, up, down, interval), str(raw.get("conditionId") or "")
        with self._market_cache_lock:
            self._market_cache = {
                key: value for key, value in self._market_cache.items()
                if key[2] >= epoch - 300
            }
            self._market_cache[cache_key] = result
        return result

    def _observe_asset(self, asset: str, interval: str, epoch: int, remaining: int) -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal, int, Decimal, Decimal, Decimal, Decimal, Decimal, bool, bool, CryptoMarket, str] | None:
        market_row = self._market(asset, interval, epoch, remaining)
        if market_row is None:
            return None
        market, condition_id = market_row
        spot_data = self._spot_features(asset, epoch, interval)
        if spot_data is not None:
            (
                chainlink_spot,
                chainlink_open,
                binance_spot,
                predicted_spot,
                predicted_basis_bps,
                predicted_basis_pairs,
                predicted_lead_seconds,
                move_15s,
                move_60s,
                move_180s,
                volatility,
                momentum_ready,
            ) = spot_data
            return (
                chainlink_spot,
                chainlink_open,
                binance_spot,
                predicted_spot,
                predicted_basis_bps,
                predicted_basis_pairs,
                predicted_lead_seconds,
                move_15s,
                move_60s,
                move_180s,
                volatility,
                momentum_ready,
                True,
                market,
                condition_id,
            )
        chainlink_latest = self._prices.latest("chainlink", asset, max_age=max(PRICE_STREAM_STALE_SECONDS, 12))
        chainlink_open = self._settlement_open_for_epoch(asset, epoch, interval)
        binance_latest = self._prices.latest("binance", asset, max_age=6)
        if binance_latest is None:
            self._prices.seed_binance_recent(asset)
            binance_latest = self._prices.latest("binance", asset, max_age=6)
        current = chainlink_latest or binance_latest
        target = chainlink_open
        return (
            current[1] if current else Decimal("0"),
            target[1] if target else Decimal("0"),
            binance_latest[1] if binance_latest else Decimal("0"),
            current[1] if current else Decimal("0"),
            Decimal("0"),
            0,
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            False,
            False,
            market,
            condition_id,
        )

    def _prefetch_epoch(self, interval: str, epoch: int, duration: int) -> None:
        key = (interval, epoch)
        now = time.monotonic()
        with self._prefetch_lock:
            if now - self._prefetched_epochs.get(key, 0) < 5:
                return
            self._prefetched_epochs[key] = now
            self._prefetched_epochs = {
                cached_key: cached_at for cached_key, cached_at in self._prefetched_epochs.items()
                if cached_key[1] >= epoch - duration
            }

        def worker() -> None:
            remaining = max(0, epoch + duration - int(time.time()))
            for asset in ADAPTIVE_ASSETS:
                try:
                    self._market(asset, interval, epoch, remaining)
                except Exception:  # noqa: BLE001
                    continue

        threading.Thread(target=worker, name=f"adaptive-prefetch-{interval}-{epoch}", daemon=True).start()

    def _streamed_side(self, side: SideQuote) -> tuple[SideQuote, bool]:
        quote = self._stream.quote(side.token_id)
        if quote is None:
            return side, False
        return SideQuote(
            side.outcome,
            side.token_id,
            quote["bid"] if quote["bid"] > 0 else side.best_bid,
            quote["ask"] if quote["ask"] > 0 else side.best_ask,
            quote.get("ask_depth", Decimal("0")) if quote.get("ask_depth", Decimal("0")) > 0 else side.ask_shares,
        ), True

    def _quote_payload(self, side: SideQuote) -> dict[str, str]:
        return {
            "bid": decimal_text(side.best_bid),
            "ask": decimal_text(side.best_ask),
            "depth": decimal_text(side.ask_shares),
            "token_id": side.token_id,
        }

    def _with_live_quotes(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        payload = copy.deepcopy(snapshot)
        for market in (payload.get("markets") or {}).values():
            if not isinstance(market, dict) or market.get("status") != "live":
                continue
            live = False
            quote_sources: list[str] = []
            for key in ("up", "down"):
                side = market.get(key)
                if not isinstance(side, dict):
                    continue
                token_id = str(side.get("token_id") or "")
                quote = self._stream.quote(token_id) if token_id else None
                if quote is None:
                    continue
                side["bid"] = decimal_text(quote["bid"])
                side["ask"] = decimal_text(quote["ask"])
                side["depth"] = decimal_text(quote["ask_depth"])
                quote_sources.append(str(quote.get("source") or ""))
                live = True
            if live:
                market["source"] = (
                    "websocket" if "websocket" in quote_sources
                    else "price_api" if "price_api" in quote_sources
                    else "fast_book"
                )
                market["quote_refreshed_at"] = datetime.now(timezone.utc).isoformat()
        if payload:
            payload["served_at"] = datetime.now(timezone.utc).isoformat()
        return payload

    @staticmethod
    def _decision_reason(features: MomentumFeatures) -> str:
        if not STRATEGY.entry_elapsed_min <= features.elapsed_seconds <= STRATEGY.entry_elapsed_max:
            return "窗口外"
        if abs(features.move_from_open_bps) < STRATEGY.min_open_move_bps:
            return "开盘位移不足"
        if abs(features.move_15s_bps) < STRATEGY.min_15s_momentum_bps:
            return "15s 动量不足"
        if features.move_from_open_bps * features.move_15s_bps <= 0:
            return "15s 方向冲突"
        if not STRATEGY.min_entry_price <= features.implied_price <= STRATEGY.max_entry_price:
            return "概率不在入场区间"
        if features.spread < 0 or features.spread > STRATEGY.max_spread:
            return "点差过大"
        if features.ask_depth < features.required_depth:
            return "卖一深度不足"
        return "阈值通过"

    @staticmethod
    def _tail_decision_reason(features: TailLotteryFeatures) -> str:
        if not TAIL_STRATEGY.remaining_min <= features.remaining_seconds <= TAIL_STRATEGY.remaining_max:
            return "等待尾盘窗口" if features.remaining_seconds > TAIL_STRATEGY.remaining_max else "尾盘窗口已关闭"
        if abs(features.move_from_open_bps) > TAIL_STRATEGY.max_distance_from_open_bps:
            return "距开盘过远"
        if abs(features.move_15s_bps) < TAIL_STRATEGY.min_reversal_momentum_bps:
            return "尾盘反转动量不足"
        if features.move_from_open_bps * features.move_15s_bps >= 0:
            return "尾盘未反转"
        if not TAIL_STRATEGY.min_entry_price <= features.implied_price <= TAIL_STRATEGY.max_entry_price:
            return "彩票价格不在 1-5c"
        if features.spread < 0 or features.spread > TAIL_STRATEGY.max_spread:
            return "彩票点差过大"
        if features.ask_depth < features.required_depth:
            return "彩票深度不足"
        return "尾盘彩票通过"

    @staticmethod
    def _dexter_decision_reason(features: DexterFeatures) -> str:
        _direction, confidence = dexter_prediction(features)
        if features.elapsed_seconds < DEXTER_STRATEGY.entry_elapsed_min:
            return "开盘样本不足"
        if features.remaining_seconds < DEXTER_STRATEGY.exit_remaining_min:
            return "临近结算跳过"
        required_confidence = dexter_required_confidence(features.remaining_seconds)
        if confidence < required_confidence:
            return f"模型概率不足 {confidence:.2f}/{required_confidence:.2f}"
        edge = dexter_edge(features)
        if edge < DEXTER_STRATEGY.min_edge:
            return f"EV不足 {edge:.2f}/{DEXTER_STRATEGY.min_edge:.2f}"
        if not DEXTER_STRATEGY.min_entry_price <= features.implied_price <= DEXTER_STRATEGY.max_entry_price:
            return "价格不在预测入场区间"
        if features.spread < 0 or features.spread > DEXTER_STRATEGY.max_spread:
            return "点差过大"
        if features.ask_depth < features.required_depth:
            return "卖一深度不足"
        return f"模型概率通过 {confidence:.2f}/{required_confidence:.2f}; EV {edge:.2f}"

    @staticmethod
    def _dexter_dynamic_thresholds(
        base_required_confidence: Decimal,
        implied_price: Decimal,
        same_direction_count: int,
        opposite_direction_count: int,
    ) -> tuple[Decimal, Decimal]:
        min_edge = max(DEXTER_STRATEGY.min_edge, DEXTER_DYNAMIC_BASE_EDGE)
        required_confidence = base_required_confidence
        min_edge += DEXTER_REPEAT_EDGE_STEP * Decimal(max(0, same_direction_count))
        min_edge += DEXTER_OPPOSITE_EDGE_STEP * Decimal(max(0, opposite_direction_count))
        required_confidence += DEXTER_REPEAT_CONFIDENCE_STEP * Decimal(max(0, same_direction_count))
        required_confidence += DEXTER_OPPOSITE_CONFIDENCE_STEP * Decimal(max(0, opposite_direction_count))
        if DEXTER_LOW_VALUE_MIN_PRICE <= implied_price <= DEXTER_LOW_VALUE_MAX_PRICE:
            min_edge = max(min_edge, DEXTER_LOW_VALUE_MIN_EDGE)
            required_confidence = max(required_confidence, DEXTER_LOW_VALUE_MIN_CONFIDENCE)
        elif Decimal("0.50") <= implied_price < Decimal("0.60"):
            min_edge += DEXTER_EVEN_PRICE_EDGE_ADD
        elif Decimal("0.60") <= implied_price < Decimal("0.70"):
            min_edge += DEXTER_MID_PRICE_EDGE_ADD
        elif Decimal("0.70") <= implied_price < Decimal("0.85"):
            min_edge += DEXTER_HIGH_PRICE_EDGE_ADD
        elif implied_price >= Decimal("0.85"):
            min_edge += DEXTER_VERY_HIGH_PRICE_EDGE_ADD
        return min_edge, min(required_confidence, Decimal("0.95"))

    @staticmethod
    def _dexter_price_band(features: DexterFeatures) -> tuple[str, Decimal, bool]:
        if DEXTER_LOW_VALUE_MIN_PRICE <= features.implied_price <= DEXTER_LOW_VALUE_MAX_PRICE:
            return "低位价值", DEXTER_LOW_VALUE_MAX_SPREAD, True
        if DEXTER_STRATEGY.min_entry_price <= features.implied_price <= DEXTER_STRATEGY.max_entry_price:
            return "普通", DEXTER_STRATEGY.max_spread, True
        return "禁入", DEXTER_STRATEGY.max_spread, False

    @classmethod
    def _dexter_momentum_conflict(cls, features: DexterFeatures) -> bool:
        direction, _confidence = dexter_prediction(features)
        sign = Decimal("1") if direction == "UP" else Decimal("-1")
        for move in (features.move_60s_bps, features.move_180s_bps):
            if abs(move) >= DEXTER_MOMENTUM_CONFLICT_MIN_BPS and move * sign < 0:
                return True
        return False

    @staticmethod
    def _move_sign(move: Decimal, threshold: Decimal) -> int:
        if move >= threshold:
            return 1
        if move <= -threshold:
            return -1
        return 0

    @classmethod
    def _dexter_momentum_block_reason(cls, features: DexterFeatures, edge: Decimal) -> str | None:
        direction, _confidence = dexter_prediction(features)
        predicted_sign = 1 if direction == "UP" else -1
        sign_60 = cls._move_sign(features.move_60s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS)
        sign_180 = cls._move_sign(features.move_180s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS)
        conflicts_60 = sign_60 != 0 and sign_60 != predicted_sign
        conflicts_180 = sign_180 != 0 and sign_180 != predicted_sign
        if features.remaining_seconds <= DEXTER_LATE_REVERSAL_SECONDS and (conflicts_60 or conflicts_180):
            return f"尾盘动量反向 {features.remaining_seconds}s"
        if sign_60 != 0 and sign_180 != 0 and sign_60 != sign_180:
            return "60/180s 动量分歧"
        if (conflicts_60 or conflicts_180) and edge < DEXTER_MOMENTUM_CONFLICT_MIN_EDGE:
            return f"60/180s 动量冲突 EV不足 {edge:.2f}/{DEXTER_MOMENTUM_CONFLICT_MIN_EDGE:.2f}"
        if features.volatility_bps >= DEXTER_HIGH_VOLATILITY_BPS and edge < DEXTER_HIGH_VOLATILITY_MIN_EDGE:
            return f"波动过高 EV不足 {edge:.2f}/{DEXTER_HIGH_VOLATILITY_MIN_EDGE:.2f}"
        if (
            features.remaining_seconds <= DEXTER_LATE_HIGH_PRICE_SECONDS
            and features.implied_price >= DEXTER_LATE_HIGH_PRICE_MIN
            and edge < DEXTER_LATE_HIGH_PRICE_MIN_EDGE
        ):
            return f"尾盘高价 EV不足 {edge:.2f}/{DEXTER_LATE_HIGH_PRICE_MIN_EDGE:.2f}"
        return None

    @classmethod
    def _dexter_lag_ev_bonus(cls, features: DexterFeatures) -> tuple[Decimal, str]:
        direction, _confidence = dexter_prediction(features)
        predicted_sign = Decimal("1") if direction == "UP" else Decimal("-1")
        if features.remaining_seconds < 20 or features.elapsed_seconds < DEXTER_STRATEGY.entry_elapsed_min:
            return Decimal("0"), ""
        if features.implied_price <= 0 or features.implied_price > DEXTER_LAG_EV_MAX_PRICE:
            return Decimal("0"), ""
        move_15 = features.move_15s_bps * predicted_sign
        move_60 = features.move_60s_bps * predicted_sign
        move_180 = features.move_180s_bps * predicted_sign
        if move_15 < DEXTER_LAG_EV_MIN_15S_BPS:
            return Decimal("0"), ""
        if move_60 < -DEXTER_MOMENTUM_DISAGREE_MIN_BPS or move_180 < -DEXTER_MOMENTUM_DISAGREE_MIN_BPS:
            return Decimal("0"), ""
        if move_60 < DEXTER_LAG_EV_MIN_60S_BPS and abs(features.move_from_open_bps) < DEXTER_CONSENSUS_MID_MIN_DISTANCE_BPS:
            return Decimal("0"), ""
        bonus = DEXTER_LAG_EV_BASE
        bonus += max(Decimal("0"), move_15 - DEXTER_LAG_EV_MIN_15S_BPS) * DEXTER_LAG_EV_PER_15S_BP
        bonus += max(Decimal("0"), move_60 - DEXTER_LAG_EV_MIN_60S_BPS) * DEXTER_LAG_EV_PER_60S_BP
        bonus = max(Decimal("0"), min(DEXTER_LAG_EV_MAX, bonus))
        if bonus <= 0:
            return Decimal("0"), ""
        return bonus, f"Binance突变EV +{bonus:.2f} ({move_15:.1f}/{move_60:.1f}bp)"

    @classmethod
    def _dexter_all_momentum_aligned(cls, features: DexterFeatures) -> bool:
        direction, _confidence = dexter_prediction(features)
        predicted_sign = 1 if direction == "UP" else -1
        signs = [
            cls._move_sign(features.move_15s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS),
            cls._move_sign(features.move_60s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS),
            cls._move_sign(features.move_180s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS),
        ]
        return all(sign == predicted_sign for sign in signs)

    @classmethod
    def _dexter_tail_distance_block_reason(cls, features: DexterFeatures) -> str | None:
        distance = abs(features.move_from_open_bps)
        if (
            features.remaining_seconds <= DEXTER_LATE_LOW_PRICE_SECONDS
            and features.implied_price <= DEXTER_LATE_LOW_PRICE_MAX
            and distance < DEXTER_LATE_LOW_PRICE_MIN_DISTANCE_BPS
        ):
            return f"尾盘低价距开盘不足 {distance:.1f}/{DEXTER_LATE_LOW_PRICE_MIN_DISTANCE_BPS:.1f}bp"
        if (
            features.remaining_seconds <= DEXTER_FINAL_MID_PRICE_SECONDS
            and DEXTER_FINAL_MID_PRICE_MIN <= features.implied_price <= DEXTER_FINAL_MID_PRICE_MAX
            and (
                distance < DEXTER_FINAL_MID_PRICE_MIN_DISTANCE_BPS
                or not cls._dexter_all_momentum_aligned(features)
            )
        ):
            return f"最后60s中低价安全距离/动量不足 {distance:.1f}/{DEXTER_FINAL_MID_PRICE_MIN_DISTANCE_BPS:.1f}bp"
        return None

    @staticmethod
    def _consensus_mid_required_edge(remaining_seconds: int) -> Decimal:
        remaining = max(0, min(300, int(remaining_seconds)))
        if remaining >= 240:
            return DEXTER_CONSENSUS_MID_EDGE_EARLY
        if remaining >= 180:
            progress = Decimal(240 - remaining) / Decimal("60")
            return (
                DEXTER_CONSENSUS_MID_EDGE_EARLY
                + (DEXTER_CONSENSUS_MID_EDGE_OPEN - DEXTER_CONSENSUS_MID_EDGE_EARLY) * progress
            )
        if remaining >= 90:
            progress = Decimal(180 - remaining) / Decimal("90")
            return (
                DEXTER_CONSENSUS_MID_EDGE_OPEN
                + (DEXTER_CONSENSUS_MID_EDGE_MID - DEXTER_CONSENSUS_MID_EDGE_OPEN) * progress
            )
        if remaining >= 30:
            progress = Decimal(90 - remaining) / Decimal("60")
            return (
                DEXTER_CONSENSUS_MID_EDGE_MID
                + (DEXTER_CONSENSUS_MID_EDGE_LATE - DEXTER_CONSENSUS_MID_EDGE_MID) * progress
            )
        progress = Decimal(30 - remaining) / Decimal("30")
        return (
            DEXTER_CONSENSUS_MID_EDGE_LATE
            + (DEXTER_CONSENSUS_MID_EDGE_FINAL - DEXTER_CONSENSUS_MID_EDGE_LATE) * progress
        )

    @classmethod
    def _should_enter_consensus_mid(
        cls,
        features: DexterFeatures,
        raw_move_open: Decimal,
        predicted_move_open: Decimal,
        same_direction_count: int = 0,
        opposite_direction_count: int = 0,
        lag_ev_bonus: Decimal = Decimal("0"),
    ) -> tuple[bool, str]:
        direction, confidence = dexter_prediction(features)
        edge = dexter_edge(features) + lag_ev_bonus
        predicted_sign = Decimal("1") if direction == "UP" else Decimal("-1")
        raw_agrees = abs(raw_move_open) >= DEXTER_MOMENTUM_DISAGREE_MIN_BPS and raw_move_open * predicted_sign > 0
        prediction_agrees = (
            abs(predicted_move_open) >= DEXTER_MOMENTUM_DISAGREE_MIN_BPS
            and predicted_move_open * predicted_sign > 0
        )
        sign_60 = cls._move_sign(features.move_60s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS)
        sign_180 = cls._move_sign(features.move_180s_bps, DEXTER_MOMENTUM_DISAGREE_MIN_BPS)
        momentum_agrees = all(sign in {0, int(predicted_sign)} for sign in (sign_60, sign_180))
        required_edge = cls._consensus_mid_required_edge(features.remaining_seconds)
        required_edge += DEXTER_REPEAT_EDGE_STEP * Decimal(max(0, same_direction_count))
        required_edge += DEXTER_OPPOSITE_EDGE_STEP * Decimal(max(0, opposite_direction_count))
        required_confidence = DEXTER_CONSENSUS_MID_MIN_CONFIDENCE
        required_confidence += DEXTER_REPEAT_CONFIDENCE_STEP * Decimal(max(0, same_direction_count))
        required_confidence += DEXTER_OPPOSITE_CONFIDENCE_STEP * Decimal(max(0, opposite_direction_count))
        required_confidence = min(required_confidence, Decimal("0.95"))
        if not DEXTER_CONSENSUS_MID_MIN_PRICE <= features.implied_price <= DEXTER_CONSENSUS_MID_MAX_PRICE:
            return False, "共识中价价格不匹配"
        if not raw_agrees or not prediction_agrees:
            return False, "raw/pred 未同向"
        if abs(features.move_from_open_bps) < DEXTER_CONSENSUS_MID_MIN_DISTANCE_BPS:
            return False, f"共识距离不足 {abs(features.move_from_open_bps):.1f}/{DEXTER_CONSENSUS_MID_MIN_DISTANCE_BPS:.1f}bp"
        if not momentum_agrees:
            return False, "共识动量不一致"
        if confidence < required_confidence:
            return False, f"共识置信不足 {confidence:.2f}/{required_confidence:.2f}"
        if edge < required_edge:
            return False, f"共识EV不足 {edge:.2f}/{required_edge:.2f}"
        if features.spread < 0 or features.spread > DEXTER_STRATEGY.max_spread:
            return False, "点差过大"
        if features.ask_depth < features.required_depth:
            return False, "卖一深度不足"
        lag_note = f"; lag +{lag_ev_bonus:.2f}" if lag_ev_bonus > 0 else ""
        return True, f"共识中价通过 {confidence:.2f}; EV {edge:.2f}/{required_edge:.2f}{lag_note}"

    @classmethod
    def _should_enter_dexter_dynamic(
        cls,
        features: DexterFeatures,
        min_edge: Decimal,
        required_confidence: Decimal,
        lag_ev_bonus: Decimal = Decimal("0"),
    ) -> bool:
        _direction, confidence = dexter_prediction(features)
        _band, max_spread, price_ok = cls._dexter_price_band(features)
        edge = dexter_edge(features) + lag_ev_bonus
        return (
            features.elapsed_seconds >= DEXTER_STRATEGY.entry_elapsed_min
            and features.remaining_seconds >= DEXTER_STRATEGY.exit_remaining_min
            and confidence >= required_confidence
            and edge >= min_edge
            and cls._dexter_momentum_block_reason(features, edge) is None
            and cls._dexter_tail_distance_block_reason(features) is None
            and price_ok
            and Decimal("0") <= features.spread <= max_spread
            and features.ask_depth >= features.required_depth
        )

    @classmethod
    def _dexter_decision_reason_dynamic(
        cls,
        features: DexterFeatures,
        min_edge: Decimal,
        required_confidence: Decimal,
        lag_ev_bonus: Decimal = Decimal("0"),
        lag_ev_reason: str = "",
    ) -> str:
        _direction, confidence = dexter_prediction(features)
        if features.elapsed_seconds < DEXTER_STRATEGY.entry_elapsed_min:
            return "开盘样本不足"
        if features.remaining_seconds < DEXTER_STRATEGY.exit_remaining_min:
            return "临近结算跳过"
        if confidence < required_confidence:
            return f"模型概率不足 {confidence:.2f}/{required_confidence:.2f}"
        base_edge = dexter_edge(features)
        edge = base_edge + lag_ev_bonus
        if edge < min_edge:
            return f"EV不足 {edge:.2f}/{min_edge:.2f}"
        momentum_block = cls._dexter_momentum_block_reason(features, edge)
        if momentum_block:
            return momentum_block
        tail_distance_block = cls._dexter_tail_distance_block_reason(features)
        if tail_distance_block:
            return tail_distance_block
        band, max_spread, price_ok = cls._dexter_price_band(features)
        if not price_ok:
            return "价格不在预测入场区间"
        if features.spread < 0 or features.spread > max_spread:
            return "点差过大"
        if features.ask_depth < features.required_depth:
            return "卖一深度不足"
        lag_note = f"; {lag_ev_reason}; baseEV {base_edge:.2f}" if lag_ev_bonus > 0 and lag_ev_reason else ""
        if band == "低位价值":
            return f"低位价值通过 {confidence:.2f}/{required_confidence:.2f}; EV {edge:.2f}{lag_note}"
        return f"模型概率通过 {confidence:.2f}/{required_confidence:.2f}; EV {edge:.2f}{lag_note}"

    def _round_signal_counts(self, epoch: int) -> dict[tuple[str, str, str], int]:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT asset, interval, outcome, COUNT(*)
                FROM execution_attempts
                WHERE epoch = ? AND source = 'auto'
                GROUP BY asset, interval, outcome
                """,
                (epoch,),
            ).fetchall()
        return {
            (str(asset).upper(), str(interval or "5m").lower(), str(outcome).upper()): int(count or 0)
            for asset, interval, outcome, count in rows
        }

    def _round_logged_signal_counts(self, epoch: int) -> dict[tuple[str, str, str], int]:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT asset, interval, outcome, COUNT(*)
                FROM execution_attempts
                WHERE epoch = ? AND source IN ('paper_signal', 'live_signal')
                GROUP BY asset, interval, outcome
                """,
                (epoch,),
            ).fetchall()
        return {
            (str(asset).upper(), str(interval or "5m").lower(), str(outcome).upper()): int(count or 0)
            for asset, interval, outcome, count in rows
        }

    def _round_auto_counts(self, epoch: int) -> tuple[int, dict[tuple[str, str], int]]:
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT asset, interval, COUNT(*)
                FROM execution_attempts
                WHERE epoch = ? AND source = 'auto'
                GROUP BY asset, interval
                """,
                (epoch,),
            ).fetchall()
        per_asset = {
            (str(asset).upper(), str(interval or "5m").lower()): int(count or 0)
            for asset, interval, count in rows
        }
        return sum(per_asset.values()), per_asset

    def _stable_signal_count(self, epoch: int, asset: str, interval: str, outcome: str) -> int:
        key = (epoch, asset.upper(), interval.lower(), outcome.upper())
        now = time.monotonic()
        previous_count, previous_at = self._signal_stability.get(key, (0, 0.0))
        count = previous_count + 1 if now - previous_at <= DEXTER_STABLE_TICK_MAX_GAP_SECONDS else 1
        self._signal_stability[key] = (count, now)
        self._signal_stability = {
            cached_key: value
            for cached_key, value in self._signal_stability.items()
            if cached_key[0] >= epoch - 300 and now - value[1] <= 30
        }
        return count

    def _write_ml_samples(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        columns = (
            "epoch", "asset", "interval", "observed_at", "variant", "remaining_seconds", "seconds_since_start",
            "condition_id", "selected_outcome", "selected_token_id", "spot", "start_spot",
            "move_open_bps", "predicted_spot", "predicted_move_open_bps", "prediction_basis_bps",
            "prediction_basis_pairs", "prediction_lead_seconds", "move_3m_bps", "selected_bid", "selected_ask", "selected_spread",
            "selected_depth", "opposite_bid", "opposite_ask", "opposite_spread", "opposite_depth",
            "up_bid", "up_ask", "up_depth", "down_bid", "down_ask", "down_depth", "price_sum",
            "depth_ratio", "source", "eligible", "can_enter", "decision", "order_status",
            "model_up_probability", "model_down_probability", "model_base_up_probability",
            "model_empirical_up_probability", "model_sample_count", "model_scope",
        )
        placeholders = ",".join("?" for _ in columns)
        with self._connect() as db:
            db.executemany(
                f"INSERT INTO ml_samples({','.join(columns)}) VALUES({placeholders})",
                [tuple(row[column] for column in columns) for row in rows],
            )

    def _record_execution_attempt(
        self,
        *,
        source: str,
        epoch: int,
        asset: str,
        outcome: str,
        token_id: str,
        variant: str,
        order_type: str,
        limit_price: Decimal,
        shares: Decimal,
        accepted: bool,
        message: str,
        interval: str = "5m",
        order_id: str = "",
    ) -> None:
        with self._connect() as db:
            db.execute(
                """
                INSERT INTO execution_attempts(
                    created_at, source, epoch, asset, interval, outcome, token_id, variant, order_type,
                    limit_price, shares, notional_usdc, accepted, message, order_id
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    datetime.now(timezone.utc).isoformat(),
                    source,
                    epoch,
                    asset,
                    interval,
                    outcome,
                    token_id,
                    variant,
                    order_type,
                    decimal_text(limit_price),
                    decimal_text(shares),
                    decimal_text(limit_price * shares),
                    1 if accepted else 0,
                    message[:260],
                    order_id,
                ),
            )

    def _record_signal_pass(
        self,
        *,
        live: bool,
        epoch: int,
        asset: str,
        interval: str,
        outcome: str,
        token_id: str,
        variant: str,
        limit_price: Decimal,
        shares: Decimal,
        confidence: Decimal,
        required_confidence: Decimal,
        edge: Decimal,
        decision: str,
    ) -> None:
        source = "live_signal" if live else "paper_signal"
        now = time.time()
        key = (epoch, asset.upper(), interval, outcome, variant, source)
        with self._lock:
            previous = self._signal_log_seen.get(key, 0)
            if now - previous < 4:
                return
            self._signal_log_seen[key] = now
            if len(self._signal_log_seen) > 500:
                cutoff = now - 1800
                self._signal_log_seen = {seen_key: seen_at for seen_key, seen_at in self._signal_log_seen.items() if seen_at >= cutoff}
        message = (
            f"confidence={decimal_text(confidence)};"
            f"required={decimal_text(required_confidence)};"
            f"edge={decimal_text(edge)};"
            f"decision={decision}"
        )
        self._record_execution_attempt(
            source=source,
            epoch=epoch,
            asset=asset.upper(),
            interval=interval,
            outcome=outcome,
            token_id=token_id,
            variant=variant,
            order_type="SIGNAL",
            limit_price=limit_price,
            shares=shares,
            accepted=False,
            message=message,
        )
        status = "实盘信号" if live else "纸面信号"
        created_at = datetime.now(timezone.utc).isoformat()
        with self._lock:
            self.manual_orders = [{
                "asset": f"{asset.upper()} {interval}",
                "outcome": outcome,
                "price": decimal_text(limit_price),
                "ui_price": "",
                "book_price": decimal_text(limit_price),
                "actual_price": "",
                "filled_shares": "",
                "decision": status,
                "status": f"{status}通过",
                "shares": decimal_text(shares),
                "updated_at": created_at,
            }, *self.manual_orders][:50]
        self._log("signal_pass", f"{status} {asset.upper()} {outcome} @ {limit_price}; edge {edge:.2f}; {decision}")

    def _label_ml_samples(self) -> bool:
        cutoff_epoch = int(time.time()) - 308
        with self._connect() as db:
            rows = db.execute(
                """
                SELECT epoch, asset, interval
                FROM ml_samples
                WHERE label_outcome IS NULL AND epoch <= ?
                GROUP BY epoch, asset, interval
                ORDER BY epoch DESC
                LIMIT ?
                """,
                (cutoff_epoch, ML_LABEL_BATCH_LIMIT),
            ).fetchall()
        for epoch, asset, interval in rows:
            try:
                response = gamma_get(
                    f"{GAMMA_API}/markets/slug/{str(asset).casefold()}-updown-{interval}-{epoch}",
                    timeout=GAMMA_BACKGROUND_TIMEOUT,
                )
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                raw = response.json()
                outcomes = _json_list(raw.get("outcomes")) if isinstance(raw, dict) else []
                prices = _json_list(raw.get("outcomePrices")) if isinstance(raw, dict) else []
                final = {str(outcome).upper(): number(price) for outcome, price in zip(outcomes, prices, strict=False)}
                winner = self._winner_from_prices(final)
                if not winner:
                    continue
                self._winner_cache[(str(asset).casefold(), str(interval).casefold(), int(epoch))] = (time.time(), winner)
                labeled_at = datetime.now(timezone.utc).isoformat()
                with self._connect() as db:
                    sample_rows = db.execute(
                        "SELECT id, selected_outcome, selected_ask FROM ml_samples WHERE epoch = ? AND asset = ? AND interval = ? AND label_outcome IS NULL",
                        (epoch, asset, interval),
                    ).fetchall()
                    for sample_id, selected_outcome, selected_ask in sample_rows:
                        ask = number(selected_ask)
                        win = str(selected_outcome).upper() == winner
                        pnl = (Decimal("1") - ask) if win else -ask
                        db.execute(
                            """
                            UPDATE ml_samples
                            SET label_outcome = ?, label_selected_win = ?, label_pnl_at_ask = ?, labeled_at = ?
                            WHERE id = ?
                            """,
                            (winner, 1 if win else 0, decimal_text(pnl), labeled_at, sample_id),
                        )
            except Exception as exc:  # noqa: BLE001
                self._log("ml_label_wait", f"{asset} {epoch} {type(exc).__name__}")
                if isinstance(exc, httpx.TimeoutException):
                    return False
        return True

    def _label_ml_samples_async(self) -> None:
        if not self._label_lock.acquire(blocking=False):
            return

        def worker() -> None:
            try:
                self._label_ml_samples()
            finally:
                self._label_lock.release()

        threading.Thread(target=worker, name="adaptive-labeler", daemon=True).start()

    def _resolve(self) -> bool:
        for trade in list(self.active)[:SETTLEMENT_RESOLVE_BATCH_LIMIT]:
            if trade.settled:
                continue
            try:
                response = gamma_get(
                    f"{GAMMA_API}/markets/slug/{trade.asset.casefold()}-updown-{trade.interval}-{trade.epoch}",
                    timeout=GAMMA_BACKGROUND_TIMEOUT,
                )
                response.raise_for_status()
                raw = response.json()
                outcomes = _json_list(raw.get("outcomes")) if isinstance(raw, dict) else []
                prices = _json_list(raw.get("outcomePrices")) if isinstance(raw, dict) else []
                final = {str(outcome).upper(): number(price) for outcome, price in zip(outcomes, prices, strict=False)}
                result = final.get(trade.outcome, Decimal("0.5"))
                if result not in {Decimal("0"), Decimal("1")}:
                    continue
                trade.settled = True
                trade.pnl = trade.shares * (result - trade.price)
                with self._connect() as db:
                    db.execute(
                        "UPDATE adaptive_trades SET settled = 1, pnl = ? WHERE epoch = ? AND interval = ? AND token_id = ? AND created_at = ?",
                        (decimal_text(trade.pnl), trade.epoch, trade.interval, trade.token_id, trade.created_at),
                    )
                    db.execute(
                        "UPDATE rounds SET status = 'settled', settled_at = ?, note = ? WHERE epoch = ?",
                        (datetime.now(timezone.utc).isoformat(), f"official result {decimal_text(result)}", trade.epoch),
                    )
                    db.execute(
                        "INSERT INTO evolutions(epoch, observed_at, selected_variant, rationale, realized_pnl) VALUES(?,?,?,?,?)",
                        (trade.epoch, datetime.now(timezone.utc).isoformat(), trade.variant, "official 0/1 settlement recorded", decimal_text(trade.pnl)),
                    )
                self._log("settled", f"{trade.asset} {trade.variant} {trade.outcome} P/L ${trade.pnl:.2f}; redemption remains manual")
            except Exception as exc:  # noqa: BLE001
                self._log("settlement_wait", type(exc).__name__)
                if isinstance(exc, httpx.TimeoutException):
                    return False
        self.active = [trade for trade in self.active if not trade.settled]
        return True

    def _resolve_async(self) -> None:
        if not self._resolve_lock.acquire(blocking=False):
            return

        def worker() -> None:
            try:
                self._resolve()
            finally:
                self._resolve_lock.release()

        threading.Thread(target=worker, name="adaptive-settlement", daemon=True).start()

    def _start_strategy_review_loop(self) -> None:
        with self._lock:
            if self._review_thread is not None and self._review_thread.is_alive():
                return
            self._review_stop.clear()
            self._review_thread = threading.Thread(target=self._strategy_review_loop, name="adaptive-strategy-review", daemon=True)
            self._review_thread.start()

    def _strategy_review_loop(self) -> None:
        self._review_stop.wait(15)
        while not self._review_stop.is_set():
            try:
                self._run_strategy_review(window_minutes=30)
            except Exception as exc:  # noqa: BLE001
                self._log("strategy_review_error", type(exc).__name__)
            self._review_stop.wait(max(60, STRATEGY_REVIEW_INTERVAL_SECONDS))

    @staticmethod
    def _ratio(numerator: Decimal, denominator: Decimal) -> Decimal:
        return numerator / denominator if denominator > 0 else Decimal("0")

    def _threshold_backtest(self, rows: list[sqlite3.Row]) -> list[dict[str, Any]]:
        thresholds = [Decimal(value) for value in ("0.04", "0.05", "0.06", "0.08", "0.10", "0.12", "0.16")]
        results: list[dict[str, Any]] = []
        for threshold in thresholds:
            trades = wins = 0
            cost = Decimal("0")
            pnl = Decimal("0")
            for row in rows:
                outcome = str(row["selected_outcome"]).upper()
                ask = number(row["selected_ask"])
                spread = number(row["selected_spread"])
                up_probability = number(row["model_up_probability"])
                down_probability = number(row["model_down_probability"])
                confidence = up_probability if outcome == "UP" else down_probability
                remaining = int(row["remaining_seconds"] or 0)
                elapsed = int(row["seconds_since_start"] or 0)
                if DEXTER_LOW_VALUE_MIN_PRICE <= ask <= DEXTER_LOW_VALUE_MAX_PRICE:
                    required_edge = max(threshold, DEXTER_LOW_VALUE_MIN_EDGE)
                    max_spread = DEXTER_LOW_VALUE_MAX_SPREAD
                elif Decimal("0.50") <= ask < Decimal("0.60"):
                    required_edge = threshold + DEXTER_EVEN_PRICE_EDGE_ADD
                    max_spread = DEXTER_STRATEGY.max_spread
                elif Decimal("0.60") <= ask < Decimal("0.70"):
                    required_edge = threshold + DEXTER_MID_PRICE_EDGE_ADD
                    max_spread = DEXTER_STRATEGY.max_spread
                elif Decimal("0.70") <= ask < Decimal("0.85"):
                    required_edge = threshold + DEXTER_HIGH_PRICE_EDGE_ADD
                    max_spread = DEXTER_STRATEGY.max_spread
                elif ask >= Decimal("0.85"):
                    required_edge = threshold + DEXTER_VERY_HIGH_PRICE_EDGE_ADD
                    max_spread = DEXTER_STRATEGY.max_spread
                else:
                    required_edge = threshold
                    max_spread = DEXTER_STRATEGY.max_spread
                if (
                    elapsed < DEXTER_STRATEGY.entry_elapsed_min
                    or remaining < DEXTER_STRATEGY.exit_remaining_min
                    or confidence < dexter_required_confidence(remaining)
                    or confidence - ask < required_edge
                    or ask < DEXTER_STRATEGY.min_entry_price
                    or ask > DEXTER_STRATEGY.max_entry_price
                    or spread < 0
                    or spread > max_spread
                ):
                    continue
                trades += 1
                wins += 1 if int(row["label_selected_win"] or 0) else 0
                cost += ask
                pnl += number(row["label_pnl_at_ask"])
            results.append({
                "min_edge": decimal_text(threshold),
                "signals": trades,
                "wins": wins,
                "win_rate": decimal_text(self._ratio(Decimal(wins), Decimal(trades))),
                "cost": decimal_text(cost),
                "pnl": decimal_text(pnl),
                "roi": decimal_text(self._ratio(pnl, cost)),
            })
        return results

    def _run_strategy_review(self, window_minutes: int = 30) -> dict[str, Any]:
        ended = datetime.now(timezone.utc)
        started = ended.timestamp() - window_minutes * 60
        started_at = datetime.fromtimestamp(started, timezone.utc).isoformat()
        ended_at = ended.isoformat()
        history_started_at = datetime.fromtimestamp(ended.timestamp() - 6 * 3600, timezone.utc).isoformat()
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            attempt_rows = db.execute(
                """
                SELECT source, COUNT(*) AS attempts, COALESCE(SUM(accepted), 0) AS accepted
                FROM execution_attempts
                WHERE created_at >= ?
                GROUP BY source
                ORDER BY attempts DESC
                """,
                (started_at,),
            ).fetchall()
            trade_row = db.execute(
                """
                SELECT COUNT(*) AS trades,
                       COALESCE(SUM(CASE WHEN settled = 1 THEN 1 ELSE 0 END), 0) AS settled,
                       COALESCE(SUM(CASE WHEN settled = 1 THEN CAST(pnl AS REAL) ELSE 0 END), 0) AS pnl,
                       COALESCE(SUM(CASE WHEN settled = 1 THEN CAST(price AS REAL) * CAST(shares AS REAL) ELSE 0 END), 0) AS cost
                FROM adaptive_trades
                WHERE created_at >= ?
                """,
                (started_at,),
            ).fetchone()
            reason_rows = db.execute(
                """
                SELECT decision,
                       COUNT(*) AS samples,
                       COALESCE(SUM(CASE WHEN label_selected_win = 1 THEN 1 ELSE 0 END), 0) AS wins,
                       COALESCE(SUM(CAST(label_pnl_at_ask AS REAL)), 0) AS pnl,
                       COALESCE(SUM(CAST(selected_ask AS REAL)), 0) AS cost
                FROM ml_samples
                WHERE observed_at >= ? AND label_outcome IS NOT NULL
                GROUP BY decision
                ORDER BY samples DESC
                LIMIT 16
                """,
                (started_at,),
            ).fetchall()
            asset_rows = db.execute(
                """
                SELECT asset,
                       COUNT(*) AS samples,
                       COALESCE(SUM(CASE WHEN label_selected_win = 1 THEN 1 ELSE 0 END), 0) AS wins,
                       COALESCE(SUM(CAST(label_pnl_at_ask AS REAL)), 0) AS pnl,
                       COALESCE(SUM(CAST(selected_ask AS REAL)), 0) AS cost
                FROM ml_samples
                WHERE observed_at >= ? AND label_outcome IS NOT NULL
                GROUP BY asset
                ORDER BY samples DESC
                """,
                (started_at,),
            ).fetchall()
            threshold_rows = db.execute(
                """
                SELECT selected_outcome, selected_ask, selected_spread, remaining_seconds, seconds_since_start,
                       model_up_probability, model_down_probability, label_selected_win, label_pnl_at_ask
                FROM ml_samples
                WHERE observed_at >= ?
                  AND label_outcome IS NOT NULL
                  AND model_up_probability IS NOT NULL
                  AND model_down_probability IS NOT NULL
                """,
                (history_started_at,),
            ).fetchall()
            threshold_results = self._threshold_backtest(list(threshold_rows))
        attempts = [
            {"source": str(row["source"]), "attempts": int(row["attempts"] or 0), "accepted": int(row["accepted"] or 0)}
            for row in attempt_rows
        ]
        settled_cost = number(trade_row["cost"] if trade_row else 0)
        settled_pnl = number(trade_row["pnl"] if trade_row else 0)
        trades = {
            "created": int(trade_row["trades"] or 0) if trade_row else 0,
            "settled": int(trade_row["settled"] or 0) if trade_row else 0,
            "cost": decimal_text(settled_cost),
            "pnl": decimal_text(settled_pnl),
            "roi": decimal_text(self._ratio(settled_pnl, settled_cost)),
        }
        reasons = []
        for row in reason_rows:
            samples = int(row["samples"] or 0)
            wins = int(row["wins"] or 0)
            cost = number(row["cost"])
            pnl = number(row["pnl"])
            reasons.append({
                "decision": str(row["decision"]),
                "samples": samples,
                "wins": wins,
                "win_rate": decimal_text(self._ratio(Decimal(wins), Decimal(samples))),
                "pnl_per_share": decimal_text(pnl),
                "roi_per_share": decimal_text(self._ratio(pnl, cost)),
            })
        assets = []
        for row in asset_rows:
            samples = int(row["samples"] or 0)
            wins = int(row["wins"] or 0)
            cost = number(row["cost"])
            pnl = number(row["pnl"])
            assets.append({
                "asset": str(row["asset"]),
                "samples": samples,
                "wins": wins,
                "win_rate": decimal_text(self._ratio(Decimal(wins), Decimal(samples))),
                "roi_per_share": decimal_text(self._ratio(pnl, cost)),
            })
        current_min_edge = decimal_text(max(DEXTER_STRATEGY.min_edge, DEXTER_DYNAMIC_BASE_EDGE))
        current_threshold = next(
            (row for row in threshold_results if row["min_edge"] == current_min_edge),
            None,
        )
        current_roi = number(current_threshold["roi"]) if current_threshold else Decimal("0")
        eligible_thresholds = [
            row for row in threshold_results
            if int(row["signals"]) >= 20 and number(row["roi"]) > 0
        ]
        best_threshold = max(eligible_thresholds, key=lambda row: number(row["roi"]), default=None)
        should_review = (
            best_threshold is not None
            and best_threshold["min_edge"] != current_min_edge
            and number(best_threshold["roi"]) > max(current_roi, Decimal("0"))
        )
        recommendation = {
            "current_min_edge": current_min_edge,
            "best_min_edge": best_threshold["min_edge"] if should_review and best_threshold else current_min_edge,
            "basis": "6h labeled ml_samples; dynamic price-band edge filters; repeat/depth not replayed",
            "threshold_backtest": threshold_results,
            "action": "review_min_edge" if should_review else "hold",
        }
        summary = {
            "started_at": started_at,
            "ended_at": ended_at,
            "window_minutes": window_minutes,
            "attempts": attempts,
            "trades": trades,
            "reasons": reasons,
            "assets": assets,
        }
        with self._connect() as db:
            db.execute(
                """
                INSERT INTO strategy_reviews(started_at, ended_at, window_minutes, summary_json, recommendation_json)
                VALUES(?,?,?,?,?)
                """,
                (started_at, ended_at, window_minutes, json.dumps(summary), json.dumps(recommendation)),
            )
            db.execute(
                "INSERT INTO evolutions(epoch, observed_at, selected_variant, rationale, realized_pnl) VALUES(?,?,?,?,?)",
                (
                    int(ended.timestamp()) // STRATEGY_REVIEW_INTERVAL_SECONDS * STRATEGY_REVIEW_INTERVAL_SECONDS,
                    ended_at,
                    DEXTER_STRATEGY.key,
                    json.dumps({"strategy_review": summary, "recommendation": recommendation})[:1000],
                    trades["pnl"],
                ),
            )
        top_reason = reasons[0] if reasons else {"decision": "no_labeled_samples", "roi_per_share": "0", "samples": 0}
        self._log(
            "strategy_review",
            f"{window_minutes}m settled {trades['settled']}/{trades['created']} ROI {trades['roi']}; "
            f"top {top_reason['decision']} n{top_reason['samples']} roi {top_reason['roi_per_share']}; "
            f"min_edge {recommendation['current_min_edge']} -> {recommendation['best_min_edge']} {recommendation['action']}",
        )
        return {"summary": summary, "recommendation": recommendation}

    def _latest_strategy_review(self) -> dict[str, Any] | None:
        try:
            with self._connect() as db:
                row = db.execute(
                    """
                    SELECT started_at, ended_at, window_minutes, summary_json, recommendation_json
                    FROM strategy_reviews
                    ORDER BY id DESC
                    LIMIT 1
                    """
                ).fetchone()
            if not row:
                return None
            started_at, ended_at, window_minutes, summary_json, recommendation_json = row
            return {
                "started_at": str(started_at),
                "ended_at": str(ended_at),
                "window_minutes": int(window_minutes),
                "summary": json.loads(str(summary_json)),
                "recommendation": json.loads(str(recommendation_json)),
            }
        except Exception:  # noqa: BLE001
            return None

    def _execute_candidate(self, candidate: tuple[Any, ...]) -> None:
        sleeve, asset, interval, epoch, duration, condition_id, side, _features, variant, trade_notional, order_row = candidate
        protected_price = passive_buy_price(side.best_bid, side.best_ask)
        shares = Decimal("0")
        order_type = "GTC"
        try:
            minimum_shares = Decimal("5") if sleeve == "tail_lottery" else Decimal("2")
            if side.best_ask <= 0:
                order_row["status"] = "无现价"
                return
            shares = order_shares(trade_notional, protected_price, minimum_shares)
            if shares < minimum_shares:
                order_row["status"] = "数量不足"
                return
            order_row["price"] = decimal_text(protected_price)
            order_row["decision"] = f"{order_row.get('decision') or '信号通过'}; Post-only GTC挂单"
            result = create_order({
                "token_id": side.token_id,
                "side": "BUY",
                "price": decimal_text(protected_price),
                "size": decimal_text(shares),
                "order_type": order_type,
                "post_only": True,
                "trusted_best_ask": decimal_text(side.best_ask),
                "trusted_best_bid": decimal_text(side.best_bid),
                "tick_size": "0.01",
                "min_order_size": "0",
            })
            self._record_execution_attempt(
                source="auto",
                epoch=epoch,
                asset=asset.upper(),
                interval=interval,
                outcome=side.outcome,
                token_id=side.token_id,
                variant=variant.key,
                order_type=order_type,
                limit_price=protected_price,
                shares=shares,
                accepted=bool(result.get("accepted")),
                message=str(result.get("message") or ""),
                order_id=str(result.get("order_id") or ""),
            )
            signal_at = datetime.fromisoformat(str(order_row["updated_at"])).timestamp()
            self._log("execution_latency", f"{asset.upper()} {variant.key} {max(0, time.time() - signal_at):.3f}s")
            if not result.get("accepted"):
                order_row["status"] = f"{order_type} 未接受"
                self._log("rejected", f"{asset.upper()} {result.get('message') or f'{order_type} not filled'}")
                return
            with self._connect() as db:
                db.execute(
                    "INSERT OR IGNORE INTO rounds(epoch, variant, start_spot, params_json, status, started_at) VALUES(?,?,?,?,?,?)",
                    (epoch, variant.key, "multiasset", json.dumps(asdict(variant), default=str), "order_submitted", datetime.now(timezone.utc).isoformat()),
                )
            self._watch_recent_fills()
            order_row["status"] = "已挂单 · 等待成交"
            self._log("entered", f"{asset.upper()} {interval} {variant.key} {side.outcome} {shares} shares @ {protected_price} post-only {order_type}; trade recorded after fill")
        except Exception as exc:  # noqa: BLE001
            self._record_execution_attempt(
                source="auto",
                epoch=epoch,
                asset=asset.upper(),
                interval=interval,
                outcome=side.outcome,
                token_id=side.token_id,
                variant=variant.key,
                order_type=order_type,
                limit_price=protected_price,
                shares=shares,
                accepted=False,
                message=exception_detail(exc),
            )
            order_row["status"] = "提交失败"
            self._log("rejected", f"{asset.upper()} {exception_detail(exc)}")

    def scan_once(self, execute: bool = False) -> None:
        if not self._scan_lock.acquire(blocking=False):
            return
        try:
            self._scan_once(execute=execute)
        finally:
            self._scan_lock.release()

    def _scan_once(self, execute: bool = False) -> None:
        now = int(time.time())
        base_epoch = now // 300 * 300
        base_remaining = base_epoch + 300 - now
        try:
            current_time = time.time()
            if self.active and current_time - self._last_resolve_at >= 60:
                self._last_resolve_at = current_time
                self._resolve_async()
            if current_time - self._last_label_at >= 180:
                self._last_label_at = current_time
                self._label_ml_samples_async()
            can_enter = execute
            if self.stop_at is not None and time.time() >= self.stop_at:
                self._log("duration_elapsed", "configured monitoring duration reached")
                self._stop.set()
                return
            if self._next_epoch == 0 or base_epoch > self._next_epoch:
                self._next_epoch = base_epoch
            base_variant = DEXTER_STRATEGY
            requests: list[tuple[str, str, int, int, int]] = []
            for interval, duration in ADAPTIVE_INTERVALS.items():
                epoch = now // duration * duration
                remaining = epoch + duration - now
                requests.extend((asset, interval, epoch, remaining, duration) for asset in ADAPTIVE_ASSETS)
                if remaining <= ADAPTIVE_NEXT_MARKET_PREFETCH_SECONDS:
                    self._prefetch_epoch(interval, epoch + duration, duration)
            observations: dict[tuple[str, str], tuple[Decimal, Decimal, Decimal, Decimal, Decimal, Decimal, Decimal, bool, bool, CryptoMarket, str, int, int]] = {}
            observation_errors: dict[str, str] = {}
            pool = ThreadPoolExecutor(max_workers=len(requests))
            try:
                futures = {
                    pool.submit(self._observe_asset, asset, interval, epoch, remaining): (asset, interval, epoch, remaining, duration)
                    for asset, interval, epoch, remaining, duration in requests
                }
                pending = set(futures)
                deadline = time.monotonic() + 2.6
                while pending and time.monotonic() < deadline:
                    done, pending = wait(pending, timeout=max(0.01, deadline - time.monotonic()), return_when=FIRST_COMPLETED)
                    for future in done:
                        asset, interval, epoch, _remaining, duration = futures[future]
                        try:
                            observed = future.result()
                        except Exception as exc:  # noqa: BLE001
                            observation_errors[f"{asset}-{interval}"] = type(exc).__name__
                            continue
                        if observed is None:
                            observation_errors[f"{asset}-{interval}"] = "market_unavailable"
                            continue
                        observations[(asset, interval)] = (*observed, epoch, duration)
                for future in pending:
                    asset, interval, _epoch, _remaining, _duration = futures[future]
                    observation_errors[f"{asset}-{interval}"] = "scan_timeout"
                    future.cancel()
            finally:
                pool.shutdown(wait=False, cancel_futures=True)
            tokens = {
                side.token_id: (f"{asset.upper()} {interval}", side.outcome)
                for (asset, interval), (_chainlink, _open, _binance, _predicted, _basis, _basis_pairs, _lead, _move_15s, _move_60s, _move_180s, _volatility, _momentum_ready, _ready, market, _condition_id, _epoch, _duration) in observations.items()
                for side in (market.up, market.down)
            }
            if tokens:
                self._stream.subscribe(tokens)
                threading.Thread(target=self._stream.refresh_books, name="adaptive-book-prime", daemon=True).start()
            market_snapshot: dict[str, Any] = {}
            order_rows: list[dict[str, Any]] = []
            ml_rows: list[dict[str, Any]] = []
            candidates: list[tuple[str, str, str, int, int, str, SideQuote, Any, Any, Decimal, dict[str, Any]]] = []
            signal_counts = self._round_signal_counts(base_epoch)
            logged_signal_counts = self._round_logged_signal_counts(base_epoch)
            auto_order_count, auto_asset_counts = self._round_auto_counts(base_epoch)
            for asset, interval, epoch, remaining, duration in requests:
                market_key = f"{asset}-{interval}"
                display_asset = f"{asset.upper()} {interval}"
                observed = observations.get((asset, interval))
                if observed is None:
                    previous = (self.snapshot.get("markets") or {}).get(market_key) if isinstance(self.snapshot, dict) else None
                    order_rows.append({
                        "asset": display_asset, "outcome": "-", "price": "-", "decision": "市场不可用",
                        "status": "等待行情", "epoch": epoch, "interval": interval, "result": "",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                    })
                    previous_epoch = int(number(previous.get("epoch"))) if isinstance(previous, dict) else 0
                    if isinstance(previous, dict) and previous.get("status") == "live" and previous_epoch == epoch:
                        carried = copy.deepcopy(previous)
                        carried["reason"] = observation_errors.get(market_key, "market_unavailable")
                        carried["eligible"] = False
                        carried["decision"] = "行情刷新超时"
                        carried["carried_forward"] = True
                        end_at = str(carried.get("end_at") or "")
                        try:
                            carried["remaining"] = max(0, int(datetime.fromisoformat(end_at).timestamp() - time.time()))
                        except ValueError:
                            carried["remaining"] = remaining
                        market_snapshot[market_key] = carried
                    else:
                        market_snapshot[market_key] = {"status": "unavailable", "reason": observation_errors.get(market_key, "market_unavailable")}
                    continue
                (
                    chainlink_spot,
                    start_spot,
                    binance_spot,
                    predicted_spot,
                    predicted_basis_bps,
                    predicted_basis_pairs,
                    predicted_lead_seconds,
                    move_15s,
                    move_60s,
                    move_180s,
                    volatility,
                    momentum_ready,
                    signal_ready,
                    market,
                    condition_id,
                    epoch,
                    duration,
                ) = observed
                remaining = epoch + duration - now
                elapsed = duration - remaining
                up, up_ws = self._streamed_side(market.up)
                down, down_ws = self._streamed_side(market.down)
                streamed_market = CryptoMarket(market.asset, market.remaining_seconds, up, down, market.interval)
                price_ready = signal_ready and chainlink_spot > 0 and start_spot > 0 and binance_spot > 0
                move_open = (chainlink_spot / start_spot - Decimal("1")) * Decimal("10000") if price_ready else Decimal("0")
                predicted_move_open = (predicted_spot / start_spot - Decimal("1")) * Decimal("10000") if price_ready and predicted_spot > 0 else move_open
                prediction_agrees_with_raw = (
                    abs(move_open) >= DEXTER_MOMENTUM_DISAGREE_MIN_BPS
                    and abs(predicted_move_open) >= DEXTER_MOMENTUM_DISAGREE_MIN_BPS
                    and move_open * predicted_move_open > 0
                )
                model_move_open = (
                    (move_open + predicted_move_open) / Decimal("2")
                    if prediction_agrees_with_raw
                    else move_open
                )
                blind_probability_move = model_move_open + (move_60s * Decimal("0.10")) if price_ready else Decimal("0")
                probability_model = self._target_probability_model(asset, blind_probability_move, remaining) if price_ready else {
                    "up_probability": Decimal("0.5"),
                    "down_probability": Decimal("0.5"),
                    "base_up_probability": Decimal("0.5"),
                    "base_down_probability": Decimal("0.5"),
                    "empirical_up_probability": None,
                    "sample_count": 0,
                    "scope": "waiting",
                }
                model_up_probability = probability_model["up_probability"]
                probe_features = DexterFeatures(
                    model_move_open,
                    move_15s,
                    move_60s,
                    move_180s,
                    volatility,
                    elapsed,
                    remaining,
                    Decimal("0.50"),
                    Decimal("0"),
                    Decimal("999999"),
                    Decimal("0"),
                    model_up_probability,
                    int(probability_model["sample_count"]),
                )
                predicted_outcome, confidence = dexter_prediction(probe_features)
                required_confidence = dexter_required_confidence(remaining)
                side = streamed_market.up if predicted_outcome == "UP" else streamed_market.down
                planned_shares = order_shares(self.notional, side.best_ask, Decimal("2"))
                features = DexterFeatures(
                    model_move_open,
                    move_15s,
                    move_60s,
                    move_180s,
                    volatility,
                    elapsed,
                    remaining,
                    side.best_ask,
                    side.spread,
                    side.ask_shares,
                    max(Decimal("2"), planned_shares * DEXTER_STRATEGY.depth_multiplier),
                    model_up_probability,
                    int(probability_model["sample_count"]),
                )
                sleeve = "dexter_predictor"
                variant = DEXTER_STRATEGY
                trade_notional = self.notional
                base_edge = dexter_edge(features)
                lag_ev_bonus, lag_ev_reason = self._dexter_lag_ev_bonus(features)
                edge = base_edge + lag_ev_bonus
                signal_key = (asset.upper(), interval.lower(), side.outcome)
                same_direction_count = signal_counts.get(signal_key, 0)
                opposite_direction_count = sum(
                    count
                    for (count_asset, count_interval, count_outcome), count in signal_counts.items()
                    if count_asset == asset.upper() and count_interval == interval.lower() and count_outcome != side.outcome
                )
                dynamic_min_edge, dynamic_required_confidence = self._dexter_dynamic_thresholds(
                    required_confidence,
                    side.best_ask,
                    same_direction_count,
                    opposite_direction_count,
                )
                eligible = (
                    price_ready
                    and self._should_enter_dexter_dynamic(features, dynamic_min_edge, dynamic_required_confidence, lag_ev_bonus)
                )
                if price_ready:
                    decision = self._dexter_decision_reason_dynamic(
                        features,
                        dynamic_min_edge,
                        dynamic_required_confidence,
                        lag_ev_bonus,
                        lag_ev_reason,
                    )
                elif start_spot <= 0:
                    decision = "等待 Chainlink 开盘价"
                elif chainlink_spot <= 0:
                    decision = "等待 Chainlink 价格流"
                else:
                    decision = "等待 Binance 价格流"
                if price_ready and not eligible:
                    consensus_eligible, consensus_reason = self._should_enter_consensus_mid(
                        features,
                        move_open,
                        predicted_move_open,
                        same_direction_count,
                        opposite_direction_count,
                        lag_ev_bonus,
                    )
                    if consensus_eligible:
                        eligible = True
                        decision = consensus_reason
                    elif decision.startswith("模型概率不足") or decision.startswith("EV不足"):
                        decision = consensus_reason
                stable_signal_count = 0
                if eligible and DEXTER_STABLE_TICKS_REQUIRED > 1:
                    stable_signal_count = self._stable_signal_count(epoch, asset, interval, side.outcome)
                    if stable_signal_count < DEXTER_STABLE_TICKS_REQUIRED:
                        eligible = False
                        decision = f"等待连续确认 {stable_signal_count}/{DEXTER_STABLE_TICKS_REQUIRED}"
                if eligible and DEXTER_MAX_SIGNALS_PER_ROUND_SIDE >= 0:
                    logged_count = logged_signal_counts.get(signal_key, 0)
                    if logged_count >= DEXTER_MAX_SIGNALS_PER_ROUND_SIDE:
                        eligible = False
                        decision = f"本轮信号上限 {logged_count}/{DEXTER_MAX_SIGNALS_PER_ROUND_SIDE}"
                auto_asset_key = (asset.upper(), interval.lower())
                if eligible and can_enter:
                    if auto_order_count >= ADAPTIVE_MAX_AUTO_ORDERS_PER_ROUND:
                        eligible = False
                        decision = f"本轮自动单上限 {auto_order_count}/{ADAPTIVE_MAX_AUTO_ORDERS_PER_ROUND}"
                    elif auto_asset_counts.get(auto_asset_key, 0) >= ADAPTIVE_MAX_AUTO_ORDERS_PER_ASSET:
                        eligible = False
                        decision = f"{asset.upper()} 本轮自动单上限 {auto_asset_counts.get(auto_asset_key, 0)}/{ADAPTIVE_MAX_AUTO_ORDERS_PER_ASSET}"
                opposite = streamed_market.down if side.outcome == "UP" else streamed_market.up
                selected_depth = side.ask_shares
                opposite_depth = opposite.ask_shares
                total_depth = selected_depth + opposite_depth
                depth_ratio = selected_depth / total_depth if total_depth > 0 else Decimal("0")
                source = "fast_book" if up_ws and down_ws else "rest_seed"
                observed_at = datetime.now(timezone.utc).isoformat()
                order_row = {
                    "asset": display_asset, "outcome": side.outcome, "price": decimal_text(side.best_ask),
                    "decision": decision,
                    "status": "实盘信号" if eligible and can_enter else ("纸面信号" if eligible else "未触发"),
                    "edge": decimal_text(edge),
                    "base_edge": decimal_text(base_edge),
                    "lag_ev_bonus": decimal_text(lag_ev_bonus),
                    "epoch": epoch,
                    "interval": interval,
                    "result": "",
                    "updated_at": observed_at,
                }
                order_rows.append(order_row)
                settlement_open = self._prices.first_at_or_after("chainlink", asset, epoch, max_lag=4)
                settlement_now = self._prices.latest("chainlink", asset, max_age=max(PRICE_STREAM_STALE_SECONDS, 12))
                market_snapshot[market_key] = {
                    "status": "live", "source": source,
                    "interval": interval,
                    "duration_seconds": duration,
                    "epoch": epoch,
                    "slug": f"{asset}-updown-{interval}-{epoch}",
                    "start_at": datetime.fromtimestamp(epoch, timezone.utc).isoformat(),
                    "end_at": datetime.fromtimestamp(epoch + duration, timezone.utc).isoformat(),
                    "remaining": remaining, "price_ready": price_ready, "momentum_ready": momentum_ready, "spot": decimal_text(chainlink_spot), "binance_spot": decimal_text(binance_spot),
                    "predicted_spot": decimal_text(predicted_spot),
                    "start_spot": decimal_text(start_spot), "move_open_bps": decimal_text(move_open),
                    "predicted_move_open_bps": decimal_text(predicted_move_open),
                    "prediction_basis_bps": decimal_text(predicted_basis_bps),
                    "prediction_basis_pairs": predicted_basis_pairs,
                    "prediction_lead_seconds": decimal_text(predicted_lead_seconds),
                    "settlement_source": "chainlink" if settlement_open is not None and settlement_now is not None else "",
                    "settlement_spot": decimal_text(settlement_now[1]) if settlement_now is not None else "",
                    "settlement_start_spot": decimal_text(settlement_open[1]) if settlement_open is not None else "",
                    "move_15s_bps": decimal_text(move_15s), "move_60s_bps": decimal_text(move_60s),
                    "move_180s_bps": decimal_text(move_180s), "volatility_bps": decimal_text(volatility),
                    "confidence": decimal_text(confidence),
                    "required_confidence": decimal_text(dynamic_required_confidence),
                    "edge": decimal_text(edge),
                    "base_edge": decimal_text(base_edge),
                    "lag_ev_bonus": decimal_text(lag_ev_bonus),
                    "lag_ev_reason": lag_ev_reason,
                    "min_edge": decimal_text(dynamic_min_edge),
                    "model_up_probability": decimal_text(probability_model["up_probability"]),
                    "model_down_probability": decimal_text(probability_model["down_probability"]),
                    "model_base_up_probability": decimal_text(probability_model["base_up_probability"]),
                    "model_empirical_up_probability": probability_model["empirical_up_probability"],
                    "model_sample_count": probability_model["sample_count"],
                    "model_scope": probability_model["scope"],
                    "up": self._quote_payload(up),
                    "down": self._quote_payload(down),
                    "eligible": eligible, "decision": decision, "strategy_leg": sleeve,
                    "stable_signal_count": stable_signal_count,
                    "stable_signal_required": DEXTER_STABLE_TICKS_REQUIRED,
                }
                if price_ready and momentum_ready:
                    ml_rows.append({
                        "epoch": epoch,
                        "asset": asset.upper(),
                        "interval": interval,
                        "observed_at": observed_at,
                        "variant": variant.key,
                        "remaining_seconds": remaining,
                        "seconds_since_start": duration - remaining,
                        "condition_id": condition_id,
                        "selected_outcome": side.outcome,
                        "selected_token_id": side.token_id,
                        "spot": decimal_text(chainlink_spot),
                        "start_spot": decimal_text(start_spot),
                        "move_open_bps": decimal_text(move_open),
                        "predicted_spot": decimal_text(predicted_spot),
                        "predicted_move_open_bps": decimal_text(predicted_move_open),
                        "prediction_basis_bps": decimal_text(predicted_basis_bps),
                        "prediction_basis_pairs": predicted_basis_pairs,
                        "prediction_lead_seconds": decimal_text(predicted_lead_seconds),
                        "move_3m_bps": decimal_text(move_60s),
                        "selected_bid": decimal_text(side.best_bid),
                        "selected_ask": decimal_text(side.best_ask),
                        "selected_spread": decimal_text(side.spread),
                        "selected_depth": decimal_text(selected_depth),
                        "opposite_bid": decimal_text(opposite.best_bid),
                        "opposite_ask": decimal_text(opposite.best_ask),
                        "opposite_spread": decimal_text(opposite.spread),
                        "opposite_depth": decimal_text(opposite_depth),
                        "up_bid": decimal_text(up.best_bid),
                        "up_ask": decimal_text(up.best_ask),
                        "up_depth": decimal_text(up.ask_shares),
                        "down_bid": decimal_text(down.best_bid),
                        "down_ask": decimal_text(down.best_ask),
                        "down_depth": decimal_text(down.ask_shares),
                        "price_sum": decimal_text(side.best_ask + opposite.best_ask),
                        "depth_ratio": decimal_text(depth_ratio),
                        "source": source,
                        "eligible": 1 if eligible else 0,
                        "can_enter": 1 if can_enter else 0,
                        "decision": decision,
                        "order_status": str(order_row["status"]),
                        "model_up_probability": decimal_text(probability_model["up_probability"]),
                        "model_down_probability": decimal_text(probability_model["down_probability"]),
                        "model_base_up_probability": decimal_text(probability_model["base_up_probability"]),
                        "model_empirical_up_probability": probability_model["empirical_up_probability"],
                        "model_sample_count": int(probability_model["sample_count"]),
                        "model_scope": probability_model["scope"],
                    })
                if eligible:
                    self._record_signal_pass(
                        live=can_enter,
                        epoch=epoch,
                        asset=asset,
                        interval=interval,
                        outcome=side.outcome,
                        token_id=side.token_id,
                        variant=variant.key,
                        limit_price=side.best_ask,
                        shares=planned_shares,
                        confidence=confidence,
                        required_confidence=dynamic_required_confidence,
                        edge=edge,
                        decision=decision,
                    )
                    logged_signal_counts[signal_key] = logged_signal_counts.get(signal_key, 0) + 1
                    if can_enter:
                        signal_counts[signal_key] = signal_counts.get(signal_key, 0) + 1
                        auto_order_count += 1
                        auto_asset_counts[auto_asset_key] = auto_asset_counts.get(auto_asset_key, 0) + 1
                        candidates.append((sleeve, asset, interval, epoch, duration, condition_id, side, features, variant, trade_notional, order_row))
            payload = {
                "window": "5m", "remaining": base_remaining,
                "variant": DEXTER_STRATEGY.key, "markets": market_snapshot,
                "orders": order_rows, "generated_at": datetime.now(timezone.utc).isoformat(),
            }
            with self._connect() as db:
                db.execute("INSERT INTO observations(epoch, observed_at, payload_json) VALUES(?,?,?)", (base_epoch, datetime.now(timezone.utc).isoformat(), json.dumps(payload)))
            self._write_ml_samples(ml_rows)
            with self._lock:
                self.last_scan_at = datetime.now(timezone.utc).isoformat()
                self.snapshot = payload
                self.last_error = ""
            decisions: dict[str, int] = {}
            for row in order_rows:
                decisions[str(row.get("decision") or row.get("status") or "-")] = decisions.get(str(row.get("decision") or row.get("status") or "-"), 0) + 1
            summary = ", ".join(f"{key}:{value}" for key, value in sorted(decisions.items()))
            self._log("scan", f"{base_variant.key}; {base_remaining}s; {summary}")
            if not execute or self._stop.is_set() or self._session_pnl() <= -ADAPTIVE_MAX_SESSION_LOSS:
                return
            if candidates:
                with ThreadPoolExecutor(max_workers=min(4, len(candidates)), thread_name_prefix="adaptive-order") as pool:
                    futures = [pool.submit(self._execute_candidate, candidate) for candidate in candidates]
                    for future in futures:
                        future.result()
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self.last_error = str(exc)
            self._log("scan_error", type(exc).__name__)

    def _loop(self) -> None:
        self._log("started", f"5m Binance Target BTC/ETH/SOL/XRP; marketable GTC ask+{MAX_SLIPPAGE} ${self.notional}")
        try:
            while not self._stop.is_set():
                if self.stop_at is not None and time.time() >= self.stop_at:
                    self._log("duration_elapsed", "configured monitoring duration reached")
                    self._stop.set()
                    break
                round_remaining = 300 - int(time.time()) % 300
                self.scan_once(execute=True)
                scan_delay = 1
                delay = min(scan_delay, max(0, self.stop_at - time.time())) if self.stop_at is not None else scan_delay
                self._stop.wait(delay)
        finally:
            with self._lock:
                self.running = False
                self.stop_at = None
                self._clear_run_state()
            self._log("stopped", "adaptive monitor stopped")

    def ensure_quote_pump(self) -> None:
        with self._lock:
            if self._quote_pump_thread is not None and self._quote_pump_thread.is_alive():
                if self._book_poll_thread is not None and self._book_poll_thread.is_alive():
                    return
            self._quote_pump_stop.clear()
            if self._quote_pump_thread is None or not self._quote_pump_thread.is_alive():
                self._quote_pump_thread = threading.Thread(target=self._quote_pump_loop, name="adaptive-quote-pump", daemon=True)
                self._quote_pump_thread.start()
            if self._book_poll_thread is None or not self._book_poll_thread.is_alive():
                self._book_poll_thread = threading.Thread(target=self._book_poll_loop, name="adaptive-book-poll", daemon=True)
                self._book_poll_thread.start()

    def _quote_pump_loop(self) -> None:
        while not self._quote_pump_stop.is_set():
            try:
                if not self.running:
                    self.scan_once(execute=False)
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self.last_error = str(exc)
            self._quote_pump_stop.wait(1)

    def _book_poll_loop(self) -> None:
        while not self._quote_pump_stop.is_set():
            try:
                self._stream.refresh_books()
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self.last_error = str(exc)
            self._quote_pump_stop.wait(0.5)

    def manual_buy(self, payload: dict[str, Any]) -> dict[str, Any]:
        token_id = str(payload.get("token_id") or "").strip()
        raw_asset = str(payload.get("asset") or "").upper()[:12]
        asset_match = re.match(r"([A-Z]+)(?:[-\s]((?:5|15)M))?", raw_asset)
        asset = (asset_match.group(1) if asset_match else raw_asset)[:8]
        interval = (asset_match.group(2).lower() if asset_match and asset_match.group(2) else "5m")
        duration = {**ADAPTIVE_INTERVALS, **dict(REPLICA_INTERVALS)}.get(interval, 300)
        epoch = int(time.time()) // duration * duration
        outcome = str(payload.get("outcome") or "").upper()[:12]
        requested = number(payload.get("notional_usdc"))
        ui_ask = number(payload.get("ui_ask"))
        if requested <= 0 or requested > MAX_ORDER_USDC:
            raise ValueError(f"手动下单金额必须在 $0 到 ${decimal_text(MAX_ORDER_USDC)} 之间")
        quote = self._stream.fresh_quote(token_id, max_age=2.0)
        quote_ask = number(quote.get("ask")) if quote is not None else Decimal("0")
        best_ask = ui_ask if ui_ask > 0 else quote_ask
        best_bid = number(quote.get("bid")) if quote is not None else Decimal("0")
        if best_ask <= 0:
            raise RuntimeError("页面当前价不可用，拒绝手动买入")
        protected_price = passive_buy_price(best_bid, best_ask)
        shares = (requested / protected_price).to_integral_value(rounding=ROUND_DOWN)
        if shares <= 0:
            raise ValueError("限额不足以买入最小数量")
        order_type = "GTC"
        label = f"{asset or 'MANUAL'} {outcome or token_id[-6:]} {shares} @ {protected_price} post-only {order_type}"
        try:
            result = create_order({
                "token_id": token_id,
                "side": "BUY",
                "price": decimal_text(protected_price),
                "size": decimal_text(shares),
                "order_type": order_type,
                "post_only": True,
                "trusted_best_ask": decimal_text(best_ask),
                "trusted_best_bid": decimal_text(best_bid),
                "tick_size": "0.01",
                "min_order_size": "0",
            })
            context = (
                f"ui_ask={decimal_text(ui_ask) if ui_ask > 0 else ''};"
                f"current_bid={decimal_text(best_bid) if best_bid > 0 else ''};"
                f"current_ask={decimal_text(best_ask)};post_only=1;{str(result.get('message') or '')}"
            )
            self._record_execution_attempt(
                source="manual",
                epoch=epoch,
                asset=asset or "MANUAL",
                interval=interval,
                outcome=outcome or "-",
                token_id=token_id,
                variant="manual",
                order_type=order_type,
                limit_price=protected_price,
                shares=shares,
                accepted=bool(result.get("accepted")),
                message=context,
                order_id=str(result.get("order_id") or ""),
            )
        except Exception as exc:  # noqa: BLE001
            detail = exception_detail(exc)
            self._record_execution_attempt(
                source="manual",
                epoch=epoch,
                asset=asset or "MANUAL",
                interval=interval,
                outcome=outcome or "-",
                token_id=token_id,
                variant="manual",
                order_type=order_type,
                limit_price=protected_price,
                shares=shares,
                accepted=False,
                message=(
                    f"ui_ask={decimal_text(ui_ask) if ui_ask > 0 else ''};"
                    f"current_bid={decimal_text(best_bid) if best_bid > 0 else ''};"
                    f"current_ask={decimal_text(best_ask)};post_only=1;{detail}"
                ),
            )
            self._log("manual_rejected", f"{label}; {detail}")
            with self._lock:
                self.manual_orders = [{
                    "asset": asset or "-",
                    "outcome": outcome or "-",
                    "price": decimal_text(protected_price),
                    "ui_price": decimal_text(ui_ask) if ui_ask > 0 else "",
                    "book_price": decimal_text(best_ask),
                    "decision": "手动点击",
                    "status": "手动失败",
                    "shares": decimal_text(shares),
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }, *self.manual_orders][:30]
            return {
                "accepted": False,
                "asset": asset,
                "outcome": outcome,
                "token_id": token_id,
                "price": decimal_text(protected_price),
                "ui_price": decimal_text(ui_ask) if ui_ask > 0 else "",
                "book_price": decimal_text(best_ask),
                "shares": decimal_text(shares),
                "result": {"error": detail, "message": detail},
            }
        if result.get("accepted"):
            self._log("manual_entered", f"{label}; trade recorded after fill")
            self._watch_recent_fills()
            status = "手动已挂单"
        else:
            self._log("manual_rejected", f"{label}; {result.get('message') or 'GTC rejected'}")
            status = "手动未接受"
        with self._lock:
            self.manual_orders = [{
                "asset": asset or "-",
                "outcome": outcome or "-",
                "price": decimal_text(protected_price),
                "ui_price": decimal_text(ui_ask) if ui_ask > 0 else "",
                "book_price": decimal_text(best_ask),
                "decision": "手动点击",
                "status": status,
                "shares": decimal_text(shares),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }, *self.manual_orders][:30]
        return {
            "accepted": bool(result.get("accepted")),
            "asset": asset,
            "outcome": outcome,
            "token_id": token_id,
            "price": decimal_text(protected_price),
            "ui_price": decimal_text(ui_ask) if ui_ask > 0 else "",
            "book_price": decimal_text(best_ask),
            "shares": decimal_text(shares),
            "result": result,
        }

    def start(self, notional: Any = None, duration_minutes: Any = None) -> dict[str, Any]:
        requested = number(notional) if notional not in (None, "") else ADAPTIVE_DEFAULT_NOTIONAL
        duration = int(number(duration_minutes)) if duration_minutes not in (None, "") else 60
        if requested <= 0 or requested > ADAPTIVE_MAX_NOTIONAL:
            raise ValueError(f"自适应单笔金额必须在 $0 到 ${decimal_text(ADAPTIVE_MAX_NOTIONAL)} 之间")
        if not 1 <= duration <= 720:
            raise ValueError("持续时间必须在 1 到 720 分钟之间")
        if not armed():
            raise PermissionError("实盘执行桥未解锁，拒绝启动自适应交易")
        client()
        check_geoblock()
        with self._lock:
            if self.running:
                return self.live_status()
            self.notional = requested
            self.duration_seconds = duration * 60
            self.stop_at = time.time() + self.duration_seconds
            self.session_started_at = time.time()
            self.last_error = ""
            self._next_epoch = 0
            self._stop.clear()
            self.running = True
            self._save_run_state()
            self._thread = threading.Thread(target=self._loop, name="binance-target-5m-bot", daemon=True)
            self._thread.start()
        return self.live_status()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        with self._lock:
            self.running = False
            self.stop_at = None
            self._clear_run_state()
        return self.live_status()

    def _state_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self.running,
                "notional_usdc": decimal_text(self.notional),
                "last_scan_at": self.last_scan_at,
                "last_error": self.last_error or None,
                "duration_minutes": self.duration_seconds // 60,
                "stop_at": datetime.fromtimestamp(self.stop_at, timezone.utc).isoformat() if self.stop_at else None,
                "snapshot": copy.deepcopy(self.snapshot),
                "events": list(self.events),
                "active_trade": asdict(self.active[0]) if self.active else None,
                "active_trades": [asdict(trade) for trade in self.active],
                "manual_orders": list(self.manual_orders),
            }

    def set_network_proxy(self, enabled: bool) -> dict[str, Any]:
        status = set_network_proxy_enabled(enabled)
        self._stream.restart()
        self._prices.restart()
        self._log("network_proxy", f"{'proxy' if status['enabled'] else 'direct'} {status.get('active_url') or 'direct'}")
        return {"network_proxy": status, "status": self.fast_status()}

    def live_status(self) -> dict[str, Any]:
        self._maybe_backfill_execution_fills()
        state = self._state_snapshot()
        return {
            "running": state["running"], "strategy_name": "5m Binance Target", "notional_usdc": state["notional_usdc"],
            "max_notional_usdc": decimal_text(ADAPTIVE_MAX_NOTIONAL), "max_session_loss_usdc": decimal_text(ADAPTIVE_MAX_SESSION_LOSS),
            "live_eligible": armed(), "last_scan_at": state["last_scan_at"], "last_error": state["last_error"],
            "duration_minutes": state["duration_minutes"], "stop_at": state["stop_at"],
            "snapshot": self._with_live_quotes(state["snapshot"]), "events": state["events"], "active_trade": state["active_trade"],
            "active_trades": state["active_trades"], "market_stream": self._stream.status(),
            "price_stream": self._prices.status(),
            "network_proxy": network_proxy_status(),
            "lead_calibration": self._lead_calibration_summary(),
            "manual_orders": state["manual_orders"],
            "order_sections": self._round_order_sections(state["snapshot"]),
            "session_pnl": decimal_text(self._session_pnl()), "variant_stats": [],
            "ml_summary": {},
            "simulation_summary": self._simulation_summary(),
            "real_pnl_curve_24h": self._real_pnl_curve_24h(),
            "strategy_review": self._latest_strategy_review(),
            "auto_redeem": {},
            "settlement_note": "独立后台进程按 Gamma 官方 0/1 结果核算，并通过 Safe Relayer 自动赎回；页面关闭不影响运行。",
        }

    def fast_status(self) -> dict[str, Any]:
        state = self._state_snapshot()
        return {
            "running": state["running"], "strategy_name": "5m Binance Target", "notional_usdc": state["notional_usdc"],
            "max_notional_usdc": decimal_text(ADAPTIVE_MAX_NOTIONAL), "max_session_loss_usdc": decimal_text(ADAPTIVE_MAX_SESSION_LOSS),
            "live_eligible": armed(), "last_scan_at": state["last_scan_at"], "last_error": state["last_error"],
            "duration_minutes": state["duration_minutes"], "stop_at": state["stop_at"],
            "snapshot": self._with_live_quotes(state["snapshot"]), "events": state["events"], "active_trade": state["active_trade"],
            "active_trades": state["active_trades"], "market_stream": self._stream.status(),
            "price_stream": self._prices.status(),
            "network_proxy": network_proxy_status(),
            "lead_calibration": self._lead_calibration_summary(),
            "manual_orders": state["manual_orders"],
            "order_sections": self._cached_order_sections(state["snapshot"]),
            "session_pnl": "0", "variant_stats": [],
            "ml_summary": {},
            "simulation_summary": self._cached_simulation_summary(),
            "real_pnl_curve_24h": self._real_pnl_curve_24h(),
            "strategy_review": {},
            "auto_redeem": {},
            "settlement_note": "独立后台进程按 Gamma 官方 0/1 结果核算，并通过 Safe Relayer 自动赎回；页面关闭不影响运行。",
        }

    def status(self) -> dict[str, Any]:
        self._maybe_backfill_execution_fills()
        with self._connect() as db:
            stats = [dict(zip(("variant", "wins", "losses", "pnl"), row, strict=True)) for row in db.execute("SELECT variant, SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END), SUM(CASE WHEN pnl <= 0 THEN 1 ELSE 0 END), COALESCE(SUM(CAST(pnl AS REAL)), 0) FROM adaptive_trades WHERE settled = 1 GROUP BY variant")]
        state = self._state_snapshot()
        return {
            "running": state["running"], "strategy_name": "5m Binance Target", "notional_usdc": state["notional_usdc"],
            "max_notional_usdc": decimal_text(ADAPTIVE_MAX_NOTIONAL), "max_session_loss_usdc": decimal_text(ADAPTIVE_MAX_SESSION_LOSS),
            "live_eligible": armed(), "last_scan_at": state["last_scan_at"], "last_error": state["last_error"],
            "duration_minutes": state["duration_minutes"], "stop_at": state["stop_at"],
            "snapshot": self._with_live_quotes(state["snapshot"]), "events": state["events"], "active_trade": state["active_trade"],
            "active_trades": state["active_trades"], "market_stream": self._stream.status(),
            "price_stream": self._prices.status(),
            "network_proxy": network_proxy_status(),
            "lead_calibration": self._lead_calibration_summary(),
            "manual_orders": self._manual_order_history() or state["manual_orders"],
            "order_sections": self._round_order_sections(state["snapshot"]),
            "session_pnl": decimal_text(self._session_pnl()), "variant_stats": stats,
            "ml_summary": self._ml_summary(),
            "simulation_summary": self._simulation_summary(),
            "real_pnl_curve_24h": self._real_pnl_curve_24h(),
            "strategy_review": self._latest_strategy_review(),
            "auto_redeem": AUTO_REDEEMER.status(),
            "settlement_note": "独立后台进程按 Gamma 官方 0/1 结果核算，并通过 Safe Relayer 自动赎回；页面关闭不影响运行。",
        }


ADAPTIVE_BOT = Adaptive15mBot()


class BridgeHandler(BaseHTTPRequestHandler):
    server_version = "PolymarketLocalBridge/1.0"

    def log_message(self, _format: str, *_args: object) -> None:
        return

    def send_json(self, body: Any, status: HTTPStatus = HTTPStatus.OK) -> None:
        encoded = json.dumps(body, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(encoded)

    def stream_payload(self) -> dict[str, Any]:
        payload = ADAPTIVE_BOT.fast_status()
        payload["events"] = payload.get("events", [])[:18]
        payload["manual_orders"] = payload.get("manual_orders", [])[:10]
        payload["active_trades"] = payload.get("active_trades", [])[:12]
        auto_redeem = payload.get("auto_redeem")
        if isinstance(auto_redeem, dict):
            auto_redeem["recent"] = auto_redeem.get("recent", [])[:1]
        return payload

    def send_sse(self) -> None:
        ADAPTIVE_BOT.ensure_quote_pump()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-transform")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        while True:
            payload = json.dumps(self.stream_payload(), ensure_ascii=False, default=str)
            frame = f": ping {int(time.time())}\nevent: status\ndata: {payload}\n\n".encode("utf-8")
            try:
                self.wfile.write(frame)
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                return
            time.sleep(0.5)

    def send_price_sse(self) -> None:
        ADAPTIVE_BOT.ensure_quote_pump()
        query = parse_qs(urlparse(self.path).query)
        asset = query.get("asset", ["btc"])[0]
        seconds = int(number(query.get("seconds", ["1800"])[0]) or 1800)
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-transform")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        while True:
            payload = json.dumps(ADAPTIVE_BOT._prices.price_series(asset, seconds=seconds), ensure_ascii=False, default=str)
            frame = f": ping {int(time.time())}\nevent: prices\ndata: {payload}\n\n".encode("utf-8")
            try:
                self.wfile.write(frame)
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                return
            time.sleep(0.5)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        try:
            if path == "/adaptive/stream":
                self.send_sse()
                return
            if path == "/prices/stream":
                self.send_price_sse()
                return
            if path == "/health":
                self.send_json({
                    "available": configured(),
                    "armed": armed(),
                    "address": redacted_address(address()) if configured() else None,
                    "signature_type": int(os.getenv("POLYMARKET_SIGNATURE_TYPE", "2")),
                    "max_order_usdc": decimal_text(MAX_ORDER_USDC),
                    "network_proxy": network_proxy_status(),
                })
                return
            if path == "/network/proxy":
                self.send_json(network_proxy_status())
                return
            if path == "/portfolio":
                positions = current_positions()
                closed = data_get("/closed-positions", {"user": address(), "limit": "100"})
                value = data_get("/value", {"user": address()})
                value_row = value[0] if isinstance(value, list) and value else value
                position_value = number(value_row.get("value")) if isinstance(value_row, dict) else Decimal("0")
                cash_balance = collateral_balance()
                self.send_json({
                    "positions": positions,
                    "closed_positions": closed if isinstance(closed, list) else [],
                    "value": value,
                    "position_value": decimal_text(position_value),
                    "cash_balance": decimal_text(cash_balance),
                    "total_equity": decimal_text(position_value + cash_balance),
                })
                return
            if path == "/account-summary":
                self.send_json(account_summary())
                return
            if path == "/prices":
                ADAPTIVE_BOT.ensure_quote_pump()
                query = parse_qs(urlparse(self.path).query)
                asset = query.get("asset", ["btc"])[0]
                seconds = int(number(query.get("seconds", ["1800"])[0]) or 1800)
                self.send_json(ADAPTIVE_BOT._prices.price_series(asset, seconds=seconds))
                return
            if path == "/orders":
                orders = client().get_open_orders()
                self.send_json({"orders": [clean_order(order) for order in (orders or [])]})
                return
            if path == "/activity":
                query = parse_qs(urlparse(self.path).query)
                limit = query.get("limit", ["40"])[0]
                activity = data_get("/activity", {"user": address(), "limit": limit})
                self.send_json({"activity": activity if isinstance(activity, list) else []})
                return
            if path == "/adaptive/status":
                ADAPTIVE_BOT.ensure_quote_pump()
                self.send_json(self.stream_payload())
                return
            self.send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"error": str(exc)}, HTTPStatus.BAD_GATEWAY)

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path not in {"/trade", "/adaptive/start", "/adaptive/stop", "/adaptive/scan", "/adaptive/manual-buy", "/network/proxy"}:
            self.send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            if not isinstance(payload, dict):
                raise ValueError("订单请求格式无效")
            if path == "/trade":
                result = create_order(payload)
                audit("trade_submitted", "accepted" if result.get("accepted") else "not accepted")
                self.send_json(result, HTTPStatus.CREATED)
                return
            if path == "/adaptive/start":
                self.send_json(ADAPTIVE_BOT.start(payload.get("notional_usdc"), payload.get("duration_minutes")), HTTPStatus.CREATED)
                return
            if path == "/adaptive/stop":
                self.send_json(ADAPTIVE_BOT.stop())
                return
            if path == "/adaptive/manual-buy":
                self.send_json(ADAPTIVE_BOT.manual_buy(payload), HTTPStatus.CREATED)
                return
            if path == "/network/proxy":
                self.send_json(ADAPTIVE_BOT.set_network_proxy(bool(payload.get("enabled"))))
                return
            ADAPTIVE_BOT.scan_once()
            self.send_json(self.stream_payload())
        except PermissionError as exc:
            audit("trade_rejected", type(exc).__name__)
            self.send_json({"error": str(exc)}, HTTPStatus.FORBIDDEN)
        except ValueError as exc:
            audit("trade_rejected", type(exc).__name__)
            self.send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except Exception as exc:  # noqa: BLE001
            audit("trade_failed", type(exc).__name__)
            self.send_json({"error": str(exc)}, HTTPStatus.BAD_GATEWAY)


if __name__ == "__main__":
    print(f"Polymarket local execution bridge listening on http://{HOST}:{PORT}")
    ThreadingHTTPServer((HOST, PORT), BridgeHandler).serve_forever()
