from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from uuid import uuid4

from polymarket_trader.models import OrderBook, OrderIntent, OrderReceipt, Portfolio, Side


@dataclass
class PaperBroker:
    portfolio: Portfolio = field(default_factory=Portfolio)

    def place_limit_order(self, intent: OrderIntent, book: OrderBook | None = None) -> OrderReceipt:
        fill_price = self._match(intent, book)
        if fill_price is None:
            return OrderReceipt(
                order_id=str(uuid4()),
                accepted=True,
                message="paper order accepted but not filled",
            )
        self.portfolio.apply_fill(intent.token_id, intent.side, intent.size, fill_price)
        return OrderReceipt(
            order_id=str(uuid4()),
            accepted=True,
            filled_size=intent.size,
            fill_price=fill_price,
            message="paper fill",
        )

    def _match(self, intent: OrderIntent, book: OrderBook | None) -> Decimal | None:
        if book is None:
            return intent.price
        if intent.side is Side.BUY:
            ask = book.best_ask
            if ask is not None and ask.price <= intent.price:
                return ask.price
            return None
        bid = book.best_bid
        if bid is not None and bid.price >= intent.price:
            return bid.price
        return None

