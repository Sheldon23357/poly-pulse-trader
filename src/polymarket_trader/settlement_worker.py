"""Durable settlement accounting and Safe redemption worker."""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import signal
import sqlite3
import subprocess
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator

import httpx
from dotenv import load_dotenv


GAMMA_API = "https://gamma-api.polymarket.com"
DATA_API = "https://data-api.polymarket.com"
ARM_VALUE = "YES_I_UNDERSTAND"
SQLITE_BUSY_TIMEOUT_MS = int(os.getenv("DASHBOARD_SQLITE_BUSY_TIMEOUT_MS", "30000"))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def number(value: Any) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0")


def decimal_text(value: Decimal) -> str:
    return format(value.normalize(), "f")


class SettlementWorker:
    def __init__(self, root: Path, interval_seconds: int = 30) -> None:
        self.root = root.resolve()
        self.db_path = self.root / ".runtime" / "adaptive-15m.sqlite3"
        self.lock_path = self.root / ".runtime" / "settlement-worker.lock"
        self.node_helper = self.root / "dashboard" / "scripts" / "redeem-safe.mjs"
        self.interval_seconds = max(10, interval_seconds)
        self.funder = (
            os.getenv("POLYMARKET_FUNDER")
            or os.getenv("POLYMARKET_FUNDER_ADDRESS")
            or ""
        ).strip()
        self.armed = (
            os.getenv("SETTLEMENT_AUTO_REDEEM") == ARM_VALUE
            or os.getenv("DASHBOARD_AUTO_REDEEM") == ARM_VALUE
        )
        self.minimum_redeem_value = number(os.getenv("SETTLEMENT_MIN_REDEEM_USDC", "0.25"))
        builder_values = (
            os.getenv("POLYMARKET_BUILDER_API_KEY") or os.getenv("BUILDER_API_KEY"),
            os.getenv("POLYMARKET_BUILDER_SECRET") or os.getenv("BUILDER_SECRET"),
            os.getenv("POLYMARKET_BUILDER_PASSPHRASE") or os.getenv("BUILDER_PASS_PHRASE"),
        )
        self.redemption_transport = "builder_relayer" if all(builder_values) else "direct_safe"
        self.stop_event = threading.Event()
        self.http = httpx.Client(timeout=10)
        self._lock_file: Any = None
        self._init_db()

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.db_path, timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
        db.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _init_db(self) -> None:
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS bot_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS adaptive_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    event TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS evolutions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    epoch INTEGER NOT NULL,
                    observed_at TEXT NOT NULL,
                    selected_variant TEXT NOT NULL,
                    rationale TEXT NOT NULL,
                    realized_pnl TEXT
                );
                CREATE TABLE IF NOT EXISTS adaptive_trades (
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
                CREATE TABLE IF NOT EXISTS redemption_jobs (
                    condition_id TEXT PRIMARY KEY,
                    slug TEXT NOT NULL,
                    token_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    size TEXT NOT NULL,
                    value_usdc TEXT NOT NULL,
                    negative_risk INTEGER NOT NULL DEFAULT 0,
                    state TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL DEFAULT 0,
                    last_error TEXT NOT NULL DEFAULT '',
                    tx_hash TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_redemption_jobs_ready
                    ON redemption_jobs(state, next_attempt_at);
                """
            )

    def acquire_lock(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_file = self.lock_path.open("a+")
        try:
            fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("settlement worker is already running") from exc
        self._lock_file.seek(0)
        self._lock_file.truncate()
        self._lock_file.write(str(os.getpid()))
        self._lock_file.flush()

    def emit(self, event: str, detail: str) -> None:
        detail = detail[:500]
        logging.info(json.dumps({"time": utc_now(), "event": event, "detail": detail}))
        with self.connect() as db:
            db.execute(
                "INSERT INTO adaptive_events(created_at, event, detail) VALUES(?,?,?)",
                (utc_now(), f"settlement_{event}", detail),
            )

    def heartbeat(self, state: str, **extra: Any) -> None:
        payload = {
            "pid": os.getpid(),
            "state": state,
            "running": state not in {"stopped", "fatal"},
            "armed": self.armed,
            "interval_seconds": self.interval_seconds,
            "minimum_redeem_usdc": decimal_text(self.minimum_redeem_value),
            "redemption_transport": self.redemption_transport,
            "updated_at": utc_now(),
            **extra,
        }
        with self.connect() as db:
            db.execute(
                "INSERT OR REPLACE INTO bot_state(key, value) VALUES('settlement_worker', ?)",
                (json.dumps(payload, ensure_ascii=True),),
            )

    @staticmethod
    def _market_slug(asset: str, interval: str, epoch: int) -> str:
        return f"{asset.casefold()}-updown-{interval}-{epoch}"

    def reconcile_trades(self) -> int:
        with self.connect() as db:
            rows = db.execute(
                """
                SELECT id, epoch, asset, interval, outcome, variant, price, shares
                FROM adaptive_trades
                WHERE settled = 0
                ORDER BY epoch
                """
            ).fetchall()
        settled = 0
        market_results: dict[str, dict[str, Decimal]] = {}
        for trade_id, epoch, asset, interval, outcome, variant, price, shares in rows:
            slug = self._market_slug(str(asset), str(interval), int(epoch))
            try:
                final = market_results.get(slug)
                if final is None:
                    response = self.http.get(f"{GAMMA_API}/markets/slug/{slug}")
                    if response.status_code == 404:
                        continue
                    response.raise_for_status()
                    raw = response.json()
                    outcomes = json.loads(raw.get("outcomes") or "[]")
                    prices = json.loads(raw.get("outcomePrices") or "[]")
                    final = {
                        str(item).upper(): number(result)
                        for item, result in zip(outcomes, prices, strict=False)
                    }
                    market_results[slug] = final
                result = final.get(str(outcome).upper(), Decimal("0.5"))
                if result not in {Decimal("0"), Decimal("1")}:
                    continue
                pnl = number(shares) * (result - number(price))
                recorded = False
                with self.connect() as db:
                    cursor = db.execute(
                        "UPDATE adaptive_trades SET settled = 1, pnl = ? WHERE id = ? AND settled = 0",
                        (decimal_text(pnl), trade_id),
                    )
                    if cursor.rowcount:
                        db.execute(
                            """
                            INSERT INTO evolutions(epoch, observed_at, selected_variant, rationale, realized_pnl)
                            VALUES(?,?,?,?,?)
                            """,
                            (epoch, utc_now(), variant, "background official 0/1 settlement", decimal_text(pnl)),
                        )
                        settled += 1
                        recorded = True
                if recorded:
                    self.emit("accounted", f"{slug} {outcome} P/L ${pnl:.4f}")
            except Exception as exc:  # noqa: BLE001
                self.emit("accounting_wait", f"{slug}: {type(exc).__name__}: {exc}")
        return settled

    def fetch_positions(self) -> list[dict[str, Any]]:
        if not self.funder:
            raise RuntimeError("POLYMARKET_FUNDER is not configured")
        response = self.http.get(
            f"{DATA_API}/positions",
            params={"user": self.funder, "sizeThreshold": "0", "limit": "500"},
        )
        response.raise_for_status()
        payload = response.json()
        return payload if isinstance(payload, list) else []

    def queue_redemptions(self, positions: list[dict[str, Any]]) -> int:
        queued = 0
        now = utc_now()
        for position in positions:
            if not bool(position.get("redeemable")):
                continue
            condition_id = str(position.get("conditionId") or "")
            slug = str(position.get("slug") or "")
            token_id = str(position.get("asset") or "")
            outcome = str(position.get("outcome") or "").upper()
            size = number(position.get("size"))
            value = number(position.get("currentValue"))
            final_price = number(position.get("curPrice"))
            if len(condition_id) != 66 or not condition_id.startswith("0x") or not slug or size <= 0:
                continue
            if final_price != Decimal("1") or value < self.minimum_redeem_value:
                with self.connect() as db:
                    db.execute(
                        """
                        UPDATE redemption_jobs
                        SET state = 'waiting_resolution', next_attempt_at = 0,
                            last_error = '', updated_at = ?
                        WHERE condition_id = ? AND state != 'redeemed'
                        """,
                        (now, condition_id),
                    )
                if final_price != Decimal("0"):
                    continue
                with self.connect() as db:
                    db.execute(
                        """
                        INSERT OR IGNORE INTO auto_redemptions(
                            checked_at, slug, condition_id, token_id, outcome, winner, size,
                            status, detail, tx_hash
                        ) VALUES(?,?,?,?,?,?,?,?,?,?)
                        """,
                        (now, slug, condition_id, token_id, outcome, "", decimal_text(size),
                         "lost", "resolved position has no redeemable value", ""),
                    )
                continue
            negative_risk = 1 if bool(position.get("negativeRisk")) else 0
            with self.connect() as db:
                before = db.total_changes
                db.execute(
                    """
                    INSERT INTO redemption_jobs(
                        condition_id, slug, token_id, outcome, size, value_usdc, negative_risk,
                        state, attempts, next_attempt_at, created_at, updated_at
                    ) VALUES(?,?,?,?,?,?,?,'ready',0,0,?,?)
                    ON CONFLICT(condition_id) DO UPDATE SET
                        slug = excluded.slug,
                        token_id = excluded.token_id,
                        outcome = excluded.outcome,
                        size = excluded.size,
                        value_usdc = excluded.value_usdc,
                        state = CASE
                            WHEN redemption_jobs.state = 'redeemed' THEN 'redeemed'
                            WHEN redemption_jobs.state = 'waiting_resolution' THEN 'ready'
                            ELSE redemption_jobs.state
                        END,
                        updated_at = excluded.updated_at
                    WHERE redemption_jobs.state != 'redeemed'
                    """,
                    (condition_id, slug, token_id, outcome, decimal_text(size), decimal_text(value),
                     negative_risk, now, now),
                )
                queued += int(db.total_changes > before)
        return queued

    def _ready_jobs(self, limit: int = 20) -> list[tuple[Any, ...]]:
        with self.connect() as db:
            return db.execute(
                """
                SELECT condition_id, slug, token_id, outcome, size, value_usdc, attempts
                FROM redemption_jobs
                WHERE state IN ('ready', 'retry') AND negative_risk = 0 AND next_attempt_at <= ?
                ORDER BY created_at
                LIMIT ?
                """,
                (time.time(), limit),
            ).fetchall()

    def redeem_ready(self) -> int:
        jobs = self._ready_jobs()
        if not jobs or not self.armed:
            return 0
        conditions = [str(row[0]) for row in jobs]
        with self.connect() as db:
            db.executemany(
                "UPDATE redemption_jobs SET state = 'submitting', attempts = attempts + 1, updated_at = ? WHERE condition_id = ?",
                [(utc_now(), condition_id) for condition_id in conditions],
            )
        try:
            result = subprocess.run(
                ["node", str(self.node_helper)],
                input=json.dumps({
                    "jobs": [
                        {"condition_id": str(row[0]), "token_id": str(row[2])}
                        for row in jobs
                    ]
                }),
                text=True,
                capture_output=True,
                cwd=self.root / "dashboard",
                timeout=300,
                check=False,
            )
            marker = next(
                (line.removeprefix("RESULT_JSON=") for line in reversed(result.stdout.splitlines())
                 if line.startswith("RESULT_JSON=")),
                "",
            )
            payload = json.loads(marker) if marker else {}
            if result.returncode != 0 or not payload.get("success"):
                error = str(payload.get("error") or result.stderr or result.stdout or "redeem helper failed")[-1000:]
                raise RuntimeError(error)
            transaction_results = {
                str(item.get("condition_id")): item
                for item in payload.get("transactions", [])
                if isinstance(item, dict) and item.get("condition_id")
            }
            if any(condition_id not in transaction_results for condition_id in conditions):
                raise RuntimeError("redeem helper returned an incomplete condition result")
            with self.connect() as db:
                for condition_id, slug, token_id, outcome, size, _value, _attempts in jobs:
                    item = transaction_results[str(condition_id)]
                    condition_tx_hash = str(item.get("tx_hash") or "")
                    item_status = str(item.get("status") or "confirmed")
                    db.execute(
                        """
                        UPDATE redemption_jobs
                        SET state = 'redeemed', tx_hash = ?, last_error = '', updated_at = ?
                        WHERE condition_id = ?
                        """,
                        (condition_tx_hash, utc_now(), condition_id),
                    )
                    db.execute(
                        """
                        INSERT OR IGNORE INTO auto_redemptions(
                            checked_at, slug, condition_id, token_id, outcome, winner, size,
                            status, detail, tx_hash
                        ) VALUES(?,?,?,?,?,?,?,?,?,?)
                        """,
                        (utc_now(), slug, condition_id, token_id, outcome, outcome, size,
                         "redeemed", f"Safe {item_status} via {payload.get('transport', 'relayer')}", condition_tx_hash),
                    )
            hashes = sorted({str(item.get("tx_hash")) for item in transaction_results.values() if item.get("tx_hash")})
            self.emit("redeemed", f"{len(jobs)} conditions handled; tx={','.join(hashes) or 'already-zero'}")
            return len(jobs)
        except Exception as exc:  # noqa: BLE001
            error = f"{type(exc).__name__}: {exc}"[:1000]
            with self.connect() as db:
                for condition_id, *_rest, attempts in jobs:
                    delay = min(1800, 30 * (2 ** min(int(attempts), 6)))
                    db.execute(
                        """
                        UPDATE redemption_jobs
                        SET state = 'retry', next_attempt_at = ?, last_error = ?, updated_at = ?
                        WHERE condition_id = ?
                        """,
                        (time.time() + delay, error, utc_now(), condition_id),
                    )
            self.emit("redeem_retry", error)
            return 0

    def job_counts(self) -> dict[str, int]:
        with self.connect() as db:
            rows = db.execute(
                "SELECT state, COUNT(*) FROM redemption_jobs GROUP BY state"
            ).fetchall()
        return {str(state): int(count) for state, count in rows}

    def scan_once(self) -> dict[str, Any]:
        self.heartbeat("scanning")
        accounted = self.reconcile_trades()
        positions = self.fetch_positions()
        queued = self.queue_redemptions(positions)
        redeemed = self.redeem_ready()
        summary = {
            "accounted": accounted,
            "positions": len(positions),
            "queued": queued,
            "redeemed": redeemed,
            "jobs": self.job_counts(),
        }
        self.heartbeat("idle", last_scan_at=utc_now(), summary=summary)
        self.emit("scan", json.dumps(summary, sort_keys=True))
        return summary

    def run(self, once: bool = False) -> None:
        self.acquire_lock()
        self.heartbeat("starting")
        self.emit("started", f"interval={self.interval_seconds}s armed={self.armed}")
        try:
            while not self.stop_event.is_set():
                try:
                    self.scan_once()
                except Exception as exc:  # noqa: BLE001
                    detail = f"{type(exc).__name__}: {exc}"
                    self.heartbeat("error", last_error=detail)
                    self.emit("error", detail)
                if once:
                    break
                self.stop_event.wait(self.interval_seconds)
        finally:
            self.heartbeat("stopped")
            self.emit("stopped", "worker stopped")
            self.http.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--interval", type=int, default=int(os.getenv("SETTLEMENT_INTERVAL_SECONDS", "30")))
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    load_dotenv(root / ".env", override=False)
    log_path = root / ".runtime" / "settlement-worker.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(log_path, maxBytes=5_000_000, backupCount=5)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("httpx").setLevel(logging.WARNING)
    worker = SettlementWorker(root, args.interval)
    signal.signal(signal.SIGTERM, lambda *_args: worker.stop_event.set())
    signal.signal(signal.SIGINT, lambda *_args: worker.stop_event.set())
    worker.run(once=args.once)


if __name__ == "__main__":
    main()
