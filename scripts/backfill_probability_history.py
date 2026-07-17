#!/usr/bin/env python3
"""Backfill historical 5m crypto probability samples for offline validation."""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import statistics
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx


ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / ".runtime" / "adaptive-15m.sqlite3"
GAMMA_API = "https://gamma-api.polymarket.com"
BINANCE_API = "https://api.binance.com"
ASSETS = ("btc", "eth", "sol", "xrp")
SAMPLE_REMAINING = (240, 180, 120, 90, 60, 30, 15, 8)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def number(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except Exception:  # noqa: BLE001
        return Decimal("0")


def json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(exist_ok=True)
    db = sqlite3.connect(db_path)
    db.execute("PRAGMA journal_mode=WAL")
    return db


def init_db(db: sqlite3.Connection) -> None:
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS historical_probability_markets (
            asset TEXT NOT NULL,
            epoch INTEGER NOT NULL,
            slug TEXT NOT NULL,
            winner TEXT NOT NULL,
            price_to_beat TEXT,
            final_price TEXT,
            volume TEXT,
            fetched_at TEXT NOT NULL,
            PRIMARY KEY(asset, epoch)
        );
        CREATE TABLE IF NOT EXISTS historical_probability_samples (
            asset TEXT NOT NULL,
            epoch INTEGER NOT NULL,
            remaining_seconds INTEGER NOT NULL,
            sample_ts INTEGER NOT NULL,
            target_price TEXT NOT NULL,
            spot_price TEXT NOT NULL,
            distance_bps TEXT NOT NULL,
            winner TEXT NOT NULL,
            source TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            PRIMARY KEY(asset, epoch, remaining_seconds)
        );
        CREATE INDEX IF NOT EXISTS idx_hist_prob_asset_remaining
            ON historical_probability_samples(asset, remaining_seconds);
        CREATE INDEX IF NOT EXISTS idx_hist_prob_epoch
            ON historical_probability_samples(epoch);
        """
    )
    db.commit()


def target_probability(distance_bps: float, remaining_seconds: int, constant: float = 6.0, slope: float = 0.08) -> float:
    distance = max(-300.0, min(300.0, distance_bps))
    remaining = max(1, min(300, int(remaining_seconds)))
    scale = max(1.5, constant + remaining * slope)
    z = max(-40.0, min(40.0, distance / scale))
    return min(0.95, max(0.05, 1.0 / (1.0 + math.exp(-z))))


def fetch_gamma_market(client: httpx.Client, asset: str, epoch: int) -> dict[str, Any] | None:
    slug = f"{asset}-updown-5m-{epoch}"
    response = client.get(f"{GAMMA_API}/markets/slug/{slug}", timeout=5)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    raw = response.json()
    outcomes = [str(item).upper() for item in json_list(raw.get("outcomes"))]
    prices = [number(item) for item in json_list(raw.get("outcomePrices"))]
    winners = [outcome for outcome, price in zip(outcomes, prices, strict=False) if price == Decimal("1")]
    if len(winners) != 1:
        return None
    event = (raw.get("events") or [{}])[0] if isinstance(raw.get("events"), list) else {}
    metadata = event.get("eventMetadata") if isinstance(event, dict) else {}
    if not isinstance(metadata, dict):
        metadata = {}
    return {
        "asset": asset.upper(),
        "epoch": epoch,
        "slug": slug,
        "winner": winners[0],
        "price_to_beat": str(metadata.get("priceToBeat") or ""),
        "final_price": str(metadata.get("finalPrice") or ""),
        "volume": str(raw.get("volume") or raw.get("volumeNum") or ""),
        "fetched_at": utc_now(),
    }


def parse_remaining(raw: str) -> tuple[int, ...]:
    return tuple(sorted({int(item) for item in raw.split(",") if item.strip()}, reverse=True))


def interval_seconds(interval: str) -> int:
    if interval.endswith("s"):
        return int(interval[:-1])
    if interval.endswith("m"):
        return int(interval[:-1]) * 60
    raise ValueError(f"unsupported interval {interval}")


def fetch_binance_klines(client: httpx.Client, asset: str, start_epoch: int, end_epoch: int, interval: str) -> dict[int, Decimal]:
    symbol = f"{asset.upper()}USDT"
    start_ms = start_epoch * 1000
    end_ms = end_epoch * 1000
    step_ms = interval_seconds(interval) * 1000
    out: dict[int, Decimal] = {}
    while start_ms <= end_ms:
        response = client.get(
            f"{BINANCE_API}/api/v3/klines",
            params={"symbol": symbol, "interval": interval, "startTime": start_ms, "endTime": end_ms, "limit": 1000},
            timeout=8,
        )
        response.raise_for_status()
        rows = response.json()
        if not rows:
            break
        for row in rows:
            ts = int(row[0]) // 1000
            out[ts] = number(row[1])
        next_ms = int(rows[-1][0]) + step_ms
        if next_ms <= start_ms:
            break
        start_ms = next_ms
        time.sleep(0.025)
    return out


def epoch_range(days: int, end_epoch: int | None) -> list[int]:
    end = end_epoch or int(time.time())
    end = (end // 300) * 300 - 600
    start = end - days * 86400
    return list(range((start // 300) * 300, end + 1, 300))


def missing_markets(db: sqlite3.Connection, epochs: list[int]) -> list[tuple[str, int]]:
    out: list[tuple[str, int]] = []
    for asset in ASSETS:
        existing = {
            int(row[0])
            for row in db.execute(
                "SELECT epoch FROM historical_probability_markets WHERE asset = ? AND epoch BETWEEN ? AND ?",
                (asset.upper(), min(epochs), max(epochs)),
            )
        }
        out.extend((asset, epoch) for epoch in epochs if epoch not in existing)
    return out


def backfill(args: argparse.Namespace) -> None:
    db = connect(Path(args.db))
    init_db(db)
    sample_remaining = parse_remaining(args.sample_remaining)
    epochs = epoch_range(args.days, args.end_epoch)
    jobs = missing_markets(db, epochs)
    print(f"epochs={len(epochs)} markets_to_fetch={len(jobs)} days={args.days}", flush=True)
    gamma_rows: list[dict[str, Any]] = []
    kept = 0

    def flush_gamma() -> None:
        nonlocal gamma_rows, kept
        if not gamma_rows:
            return
        db.executemany(
            """
            INSERT OR REPLACE INTO historical_probability_markets(
                asset, epoch, slug, winner, price_to_beat, final_price, volume, fetched_at
            ) VALUES(:asset, :epoch, :slug, :winner, :price_to_beat, :final_price, :volume, :fetched_at)
            """,
            gamma_rows,
        )
        db.commit()
        kept += len(gamma_rows)
        gamma_rows = []

    limits = httpx.Limits(max_connections=max(4, args.workers * 2), max_keepalive_connections=max(4, args.workers))
    with httpx.Client(http2=False, headers={"accept": "application/json"}, limits=limits) as client:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {pool.submit(fetch_gamma_market, client, asset, epoch): (asset, epoch) for asset, epoch in jobs}
            for index, future in enumerate(as_completed(futures), 1):
                try:
                    row = future.result()
                    if row:
                        gamma_rows.append(row)
                        if len(gamma_rows) >= 100:
                            flush_gamma()
                except Exception as exc:  # noqa: BLE001
                    asset, epoch = futures[future]
                    if args.verbose:
                        print(f"gamma_skip {asset} {epoch}: {type(exc).__name__}", flush=True)
                if index % 250 == 0:
                    print(f"gamma {index}/{len(jobs)} kept={kept + len(gamma_rows)}", flush=True)
    flush_gamma()
    rows = [
        dict(zip(("asset", "epoch", "winner", "price_to_beat", "final_price"), row, strict=True))
        for row in db.execute(
            """
            SELECT asset, epoch, winner, price_to_beat, final_price
            FROM historical_probability_markets
            WHERE epoch BETWEEN ? AND ?
            ORDER BY asset, epoch
            """,
            (min(epochs), max(epochs)),
        )
    ]
    print(f"resolved_markets={len(rows)}", flush=True)
    with httpx.Client(http2=True, headers={"accept": "application/json"}) as client:
        for asset in ASSETS:
            asset_rows = [row for row in rows if row["asset"] == asset.upper()]
            if not asset_rows:
                continue
            start = min(int(row["epoch"]) for row in asset_rows)
            end = max(int(row["epoch"]) for row in asset_rows) + 300
            print(f"binance {asset.upper()} {args.kline_interval} {datetime.fromtimestamp(start, timezone.utc).isoformat()} -> {datetime.fromtimestamp(end, timezone.utc).isoformat()}", flush=True)
            prices = fetch_binance_klines(client, asset, start, end, args.kline_interval)
            sample_rows = []
            for row in asset_rows:
                epoch = int(row["epoch"])
                target = prices.get(epoch) or number(row["price_to_beat"])
                if target <= 0:
                    continue
                for remaining in sample_remaining:
                    sample_ts = epoch + 300 - remaining
                    spot = prices.get(sample_ts)
                    if spot is None or spot <= 0:
                        continue
                    distance = (spot / target - Decimal("1")) * Decimal("10000")
                    sample_rows.append(
                        {
                            "asset": asset.upper(),
                            "epoch": epoch,
                            "remaining_seconds": remaining,
                            "sample_ts": sample_ts,
                            "target_price": str(target),
                            "spot_price": str(spot),
                            "distance_bps": str(distance),
                            "winner": row["winner"],
                            "source": f"binance_{args.kline_interval}",
                            "fetched_at": utc_now(),
                        }
                    )
            db.executemany(
                """
                INSERT OR REPLACE INTO historical_probability_samples(
                    asset, epoch, remaining_seconds, sample_ts, target_price, spot_price,
                    distance_bps, winner, source, fetched_at
                ) VALUES(
                    :asset, :epoch, :remaining_seconds, :sample_ts, :target_price, :spot_price,
                    :distance_bps, :winner, :source, :fetched_at
                )
                """,
                sample_rows,
            )
            db.commit()
            print(f"samples {asset.upper()} +{len(sample_rows)}", flush=True)


def validate(args: argparse.Namespace) -> None:
    db = connect(Path(args.db))
    init_db(db)
    rows = list(
        db.execute(
            """
            SELECT asset, epoch, remaining_seconds, CAST(distance_bps AS REAL), winner
            FROM historical_probability_samples
            WHERE ABS(CAST(distance_bps AS REAL)) <= ?
            ORDER BY epoch, asset, remaining_seconds DESC
            """,
            (args.max_abs_bps,),
        )
    )
    print(f"historical_samples={len(rows)}")
    thresholds = [float(item) for item in args.thresholds.split(",")]
    constants = [float(item) for item in args.constants.split(",")]
    slopes = [float(item) for item in args.slopes.split(",")]
    best: list[tuple[float, float, float, int, float, float]] = []
    for constant in constants:
        for slope in slopes:
            for threshold in thresholds:
                picks = []
                for asset, epoch, remaining, distance, winner in rows:
                    up = target_probability(float(distance), int(remaining), constant, slope)
                    confidence = max(up, 1 - up)
                    if confidence < threshold:
                        continue
                    predicted = "UP" if up >= 0.5 else "DOWN"
                    picks.append(1 if predicted == str(winner).upper() else 0)
                if not picks:
                    continue
                wins = sum(picks)
                best.append((wins / len(picks), constant, slope, len(picks), threshold, statistics.mean(picks)))
    best.sort(reverse=True)
    print("top parameter sets by hit rate")
    for hit, constant, slope, count, threshold, _mean in best[:12]:
        print(f"hit={hit:.2%} n={count:6d} threshold={threshold:.0%} constant={constant:g} slope={slope:g}")
    print("\ncurrent-like parameter breakdown")
    for threshold in thresholds:
        groups: dict[str, list[int]] = {}
        for asset, _epoch, remaining, distance, winner in rows:
            up = target_probability(float(distance), int(remaining), 6.0, 0.08)
            confidence = max(up, 1 - up)
            if confidence < threshold:
                continue
            predicted = "UP" if up >= 0.5 else "DOWN"
            key = f"{int(remaining):03d}s"
            groups.setdefault(key, []).append(1 if predicted == str(winner).upper() else 0)
        total = [item for values in groups.values() for item in values]
        if not total:
            continue
        print(f"threshold={threshold:.0%} n={len(total):6d} hit={sum(total)/len(total):.2%}")
        for key in sorted(groups):
            values = groups[key]
            print(f"  {key}: n={len(values):5d} hit={sum(values)/len(values):.2%}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=str(DB_PATH))
    subparsers = parser.add_subparsers(dest="command", required=True)

    backfill_parser = subparsers.add_parser("backfill")
    backfill_parser.add_argument("--days", type=int, default=3)
    backfill_parser.add_argument("--end-epoch", type=int)
    backfill_parser.add_argument("--workers", type=int, default=12)
    backfill_parser.add_argument("--kline-interval", default="1m")
    backfill_parser.add_argument("--sample-remaining", default="240,180,120,60")
    backfill_parser.add_argument("--verbose", action="store_true")
    backfill_parser.set_defaults(func=backfill)

    validate_parser = subparsers.add_parser("validate")
    validate_parser.add_argument("--thresholds", default="0.52,0.55,0.58,0.60,0.62,0.65,0.70")
    validate_parser.add_argument("--constants", default="3,6,9,12")
    validate_parser.add_argument("--slopes", default="0.04,0.08,0.12,0.16")
    validate_parser.add_argument("--max-abs-bps", type=float, default=300)
    validate_parser.set_defaults(func=validate)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
