from __future__ import annotations

from typing import Protocol

from polymarket_trader.models import MarketSnapshot, OrderBook, OrderIntent, Portfolio


class Strategy(Protocol):
    name: str

    def generate(
        self,
        market: MarketSnapshot,
        books: dict[str, OrderBook],
        portfolio: Portfolio,
    ) -> list[OrderIntent]:
        ...

