from decimal import Decimal

from polymarket_trader.config import RiskConfig
from polymarket_trader.execution.paper import PaperBroker
from polymarket_trader.models import BookLevel, OrderBook, OrderIntent, Portfolio, Side
from polymarket_trader.risk import RiskManager


def make_book() -> OrderBook:
    return OrderBook(
        token_id="token",
        market="0xabc",
        bids=(BookLevel(Decimal("0.49"), Decimal("10")),),
        asks=(BookLevel(Decimal("0.51"), Decimal("10")),),
        min_order_size=Decimal("5"),
        tick_size=Decimal("0.01"),
    )


def test_risk_rejects_large_order():
    risk = RiskManager(RiskConfig(max_order_usdc=Decimal("1")))
    intent = OrderIntent(
        market_slug="m",
        token_id="token",
        side=Side.BUY,
        price=Decimal("0.51"),
        size=Decimal("5"),
        edge=Decimal("0.05"),
        strategy="test",
        reason="test",
    )
    decision = risk.check(intent, book=make_book(), portfolio=Portfolio(), orders_approved_this_cycle=0)
    assert not decision.approved


def test_paper_broker_fills_crossing_buy():
    broker = PaperBroker()
    intent = OrderIntent(
        market_slug="m",
        token_id="token",
        side=Side.BUY,
        price=Decimal("0.51"),
        size=Decimal("5"),
        edge=Decimal("0.05"),
        strategy="test",
        reason="test",
    )
    receipt = broker.place_limit_order(intent, make_book())
    assert receipt.filled_size == Decimal("5")
    assert receipt.fill_price == Decimal("0.51")
    assert broker.portfolio.position_size("token") == Decimal("5")

