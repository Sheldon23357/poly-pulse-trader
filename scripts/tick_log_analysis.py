#!/usr/bin/env python3
"""Inspect per-scan tick decisions from the local adaptive dashboard DB."""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / ".runtime" / "adaptive-15m.sqlite3"


def as_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def default_epoch() -> int:
    return int(time.time()) // 300 * 300 - 300


def load_winners(db: sqlite3.Connection, epoch: int) -> dict[str, str]:
    rows = db.execute(
        """
        SELECT asset, label_outcome
        FROM ml_samples
        WHERE epoch = ? AND label_outcome IS NOT NULL
        GROUP BY asset, label_outcome
        """,
        (epoch,),
    ).fetchall()
    return {str(asset).lower(): str(label).upper() for asset, label in rows}


def order_by_asset(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for row in payload.get("orders") or []:
        if not isinstance(row, dict):
            continue
        asset = str(row.get("asset") or "").split(" ", 1)[0].lower()
        if asset:
            result[asset] = row
    return result


def iter_ticks(db: sqlite3.Connection, epoch: int, asset_filter: set[str] | None) -> list[dict[str, Any]]:
    rows = db.execute(
        "SELECT observed_at, payload_json FROM observations WHERE epoch = ? ORDER BY observed_at",
        (epoch,),
    ).fetchall()
    winners = load_winners(db, epoch)
    ticks: list[dict[str, Any]] = []
    for observed_at, raw_payload in rows:
        try:
            payload = json.loads(str(raw_payload))
        except json.JSONDecodeError:
            continue
        orders = order_by_asset(payload)
        for key, market in (payload.get("markets") or {}).items():
            if not isinstance(market, dict):
                continue
            asset = str(key).split("-", 1)[0].lower()
            if asset_filter and asset not in asset_filter:
                continue
            order = orders.get(asset, {})
            outcome = str(order.get("outcome") or "-").upper()
            winner = winners.get(asset, "")
            ticks.append(
                {
                    "observed_at": observed_at,
                    "asset": asset.upper(),
                    "remaining": market.get("remaining", ""),
                    "outcome": outcome,
                    "winner": winner,
                    "correct": "" if not winner or outcome == "-" else ("1" if outcome == winner else "0"),
                    "decision": market.get("decision") or order.get("decision") or "",
                    "eligible": str(bool(market.get("eligible"))).lower(),
                    "ask": (market.get(outcome.lower()) or {}).get("ask", "") if outcome in {"UP", "DOWN"} else "",
                    "edge": market.get("edge", ""),
                    "min_edge": market.get("min_edge", ""),
                    "confidence": market.get("confidence", ""),
                    "required_confidence": market.get("required_confidence", ""),
                    "move_open_bps": market.get("move_open_bps", ""),
                    "move_15s_bps": market.get("move_15s_bps", ""),
                    "move_60s_bps": market.get("move_60s_bps", ""),
                    "move_180s_bps": market.get("move_180s_bps", ""),
                    "up_ask": (market.get("up") or {}).get("ask", ""),
                    "down_ask": (market.get("down") or {}).get("ask", ""),
                }
            )
    return ticks


def print_summary(ticks: list[dict[str, Any]], epoch: int) -> None:
    print(f"epoch={epoch} start={datetime.fromtimestamp(epoch, UTC).isoformat()} ticks={len(ticks)}")
    by_asset: dict[str, list[dict[str, Any]]] = {}
    for tick in ticks:
        by_asset.setdefault(str(tick["asset"]), []).append(tick)
    for asset, rows in sorted(by_asset.items()):
        eligible = [row for row in rows if row["eligible"] == "true"]
        wrong = [row for row in eligible if row["correct"] == "0"]
        print(f"\n{asset}: ticks={len(rows)} eligible={len(eligible)} wrong_eligible={len(wrong)}")
        last_decision = None
        for row in rows:
            decision = str(row["decision"])
            changed = decision != last_decision
            if row["eligible"] == "true" or changed:
                print(
                    f"{row['observed_at']} rem={row['remaining']} {row['outcome']} "
                    f"ask={row['ask']} edge={row['edge']}/{row['min_edge']} "
                    f"conf={row['confidence']}/{row['required_confidence']} "
                    f"open={row['move_open_bps']} 60={row['move_60s_bps']} 180={row['move_180s_bps']} "
                    f"{decision}"
                )
            last_decision = decision


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--epoch", type=int, default=default_epoch())
    parser.add_argument("--asset", action="append", help="Filter to an asset, e.g. BTC. May be repeated.")
    parser.add_argument("--csv", type=Path, help="Write every tick to CSV.")
    args = parser.parse_args()

    asset_filter = {item.lower() for item in args.asset} if args.asset else None
    with sqlite3.connect(DB) as db:
        ticks = iter_ticks(db, args.epoch, asset_filter)

    if args.csv:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        with args.csv.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(ticks[0].keys()) if ticks else ["observed_at"])
            writer.writeheader()
            writer.writerows(ticks)
        print(f"wrote {len(ticks)} rows to {args.csv}")
    else:
        print_summary(ticks, args.epoch)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
