import json
from pathlib import Path

import httpx

from polymarket_trader.settlement_worker import SettlementWorker


def worker(tmp_path: Path, monkeypatch) -> SettlementWorker:
    monkeypatch.setenv("POLYMARKET_FUNDER", "0x" + "1" * 40)
    monkeypatch.delenv("SETTLEMENT_AUTO_REDEEM", raising=False)
    monkeypatch.delenv("DASHBOARD_AUTO_REDEEM", raising=False)
    return SettlementWorker(tmp_path, 30)


def test_queue_redemptions_is_idempotent(tmp_path, monkeypatch):
    service = worker(tmp_path, monkeypatch)
    condition = "0x" + "a" * 64
    position = {
        "redeemable": True,
        "conditionId": condition,
        "slug": "btc-updown-5m-1",
        "asset": "123",
        "outcome": "Up",
        "size": 5,
        "currentValue": 5,
        "curPrice": 1,
        "negativeRisk": False,
    }

    service.queue_redemptions([position])
    service.queue_redemptions([position])

    with service.connect() as db:
        rows = db.execute(
            "SELECT condition_id, state, attempts FROM redemption_jobs"
        ).fetchall()
    assert rows == [(condition, "ready", 0)]


def test_reconcile_trade_uses_official_zero_one_result(tmp_path, monkeypatch):
    service = worker(tmp_path, monkeypatch)
    with service.connect() as db:
        db.execute(
            """
            INSERT INTO adaptive_trades(
                epoch, asset, interval, condition_id, token_id, outcome, variant,
                price, shares, created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?)
            """,
            (300, "BTC", "5m", "condition", "token", "UP", "test", "0.6", "5", "now"),
        )

    def handler(request: httpx.Request) -> httpx.Response:
        payload = {"outcomes": json.dumps(["Up", "Down"]), "outcomePrices": json.dumps(["1", "0"])}
        return httpx.Response(200, json=payload, request=request)

    service.http.close()
    service.http = httpx.Client(transport=httpx.MockTransport(handler))
    assert service.reconcile_trades() == 1
    assert service.reconcile_trades() == 0

    with service.connect() as db:
        settled, pnl = db.execute(
            "SELECT settled, pnl FROM adaptive_trades"
        ).fetchone()
        evolution_count = db.execute("SELECT COUNT(*) FROM evolutions").fetchone()[0]
    assert settled == 1
    assert pnl == "2"
    assert evolution_count == 1


def test_losing_redeemable_position_is_accounted_without_job(tmp_path, monkeypatch):
    service = worker(tmp_path, monkeypatch)
    service.queue_redemptions([{
        "redeemable": True,
        "conditionId": "0x" + "b" * 64,
        "slug": "sol-updown-5m-1",
        "asset": "456",
        "outcome": "Down",
        "size": 100,
        "currentValue": 0,
        "negativeRisk": False,
    }])

    with service.connect() as db:
        jobs = db.execute("SELECT COUNT(*) FROM redemption_jobs").fetchone()[0]
        status = db.execute("SELECT status FROM auto_redemptions").fetchone()[0]
    assert jobs == 0
    assert status == "lost"
