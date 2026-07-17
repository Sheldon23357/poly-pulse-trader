from __future__ import annotations

from typing import Protocol

from polymarket_trader.models import OrderBook, OrderIntent, OrderReceipt, Portfolio


class Broker(Protocol):
    portfolio: Portfolio

    def place_limit_order(self, intent: OrderIntent, book: OrderBook | None = None) -> OrderReceipt:
        ...

