from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import uuid4


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass(frozen=True)
class OutcomeToken:
    outcome: str
    token_id: str
    price: Decimal | None = None


@dataclass(frozen=True)
class MarketSnapshot:
    id: str
    condition_id: str
    slug: str
    question: str
    active: bool
    closed: bool
    accepting_orders: bool
    enable_order_book: bool
    restricted: bool
    created_at: datetime | None
    start_date: datetime | None
    end_date: datetime | None
    description: str
    resolution_source: str | None
    liquidity: Decimal
    volume: Decimal
    best_bid: Decimal | None
    best_ask: Decimal | None
    spread: Decimal | None
    min_order_size: Decimal
    tick_size: Decimal
    tokens: tuple[OutcomeToken, ...]
    raw: dict[str, Any] = field(repr=False)


@dataclass(frozen=True)
class BookLevel:
    price: Decimal
    size: Decimal


@dataclass(frozen=True)
class OrderBook:
    token_id: str
    market: str
    bids: tuple[BookLevel, ...]
    asks: tuple[BookLevel, ...]
    min_order_size: Decimal
    tick_size: Decimal
    last_trade_price: Decimal | None = None

    @property
    def best_bid(self) -> BookLevel | None:
        return max(self.bids, key=lambda level: level.price, default=None)

    @property
    def best_ask(self) -> BookLevel | None:
        return min(self.asks, key=lambda level: level.price, default=None)

    @property
    def spread(self) -> Decimal | None:
        bid = self.best_bid
        ask = self.best_ask
        if bid is None or ask is None:
            return None
        return ask.price - bid.price


@dataclass(frozen=True)
class OrderIntent:
    market_slug: str
    token_id: str
    side: Side
    price: Decimal
    size: Decimal
    edge: Decimal
    strategy: str
    reason: str
    client_order_id: str = field(default_factory=lambda: str(uuid4()))

    @property
    def notional(self) -> Decimal:
        return self.price * self.size


@dataclass(frozen=True)
class RiskDecision:
    approved: bool
    reason: str


@dataclass(frozen=True)
class OrderReceipt:
    order_id: str
    accepted: bool
    filled_size: Decimal = Decimal("0")
    fill_price: Decimal | None = None
    message: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


@dataclass
class Portfolio:
    cash_usdc: Decimal = Decimal("1000")
    positions: dict[str, Decimal] = field(default_factory=dict)
    spent_today: Decimal = Decimal("0")
    realized_pnl_today: Decimal = Decimal("0")

    def position_size(self, token_id: str) -> Decimal:
        return self.positions.get(token_id, Decimal("0"))

    def apply_fill(self, token_id: str, side: Side, size: Decimal, price: Decimal) -> None:
        notional = size * price
        current = self.positions.get(token_id, Decimal("0"))
        if side is Side.BUY:
            self.positions[token_id] = current + size
            self.cash_usdc -= notional
            self.spent_today += notional
        else:
            self.positions[token_id] = current - size
            self.cash_usdc += notional
