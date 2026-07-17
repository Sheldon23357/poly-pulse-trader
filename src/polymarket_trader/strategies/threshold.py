from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from polymarket_trader.models import MarketSnapshot, OrderBook, OrderIntent, Portfolio, Side


@dataclass(frozen=True)
class ThresholdStrategy:
    name: str
    fair_prices: dict[str, Decimal]
    min_edge: Decimal = Decimal("0.03")
    max_price: Decimal = Decimal("0.95")
    order_size: Decimal = Decimal("5")

    @classmethod
    def from_config(cls, params: dict[str, Any]) -> "ThresholdStrategy":
        raw_fair_prices = params.get("fair_prices", {})
        fair_prices = {str(token_id): Decimal(str(price)) for token_id, price in raw_fair_prices.items()}
        return cls(
            name="threshold",
            fair_prices=fair_prices,
            min_edge=Decimal(str(params.get("min_edge", "0.03"))),
            max_price=Decimal(str(params.get("max_price", "0.95"))),
            order_size=Decimal(str(params.get("order_size", "5"))),
        )

    def generate(
        self,
        market: MarketSnapshot,
        books: dict[str, OrderBook],
        portfolio: Portfolio,
    ) -> list[OrderIntent]:
        del portfolio
        intents: list[OrderIntent] = []
        for token in market.tokens:
            fair = self.fair_prices.get(token.token_id)
            book = books.get(token.token_id)
            if fair is None or book is None:
                continue

            ask = book.best_ask
            if ask is not None and ask.price <= self.max_price:
                edge = fair - ask.price
                if edge >= self.min_edge:
                    intents.append(
                        OrderIntent(
                            market_slug=market.slug,
                            token_id=token.token_id,
                            side=Side.BUY,
                            price=ask.price,
                            size=max(self.order_size, book.min_order_size),
                            edge=edge,
                            strategy=self.name,
                            reason=f"fair={fair} ask={ask.price} outcome={token.outcome}",
                        )
                    )

            bid = book.best_bid
            if bid is not None:
                edge = bid.price - fair
                if edge >= self.min_edge:
                    intents.append(
                        OrderIntent(
                            market_slug=market.slug,
                            token_id=token.token_id,
                            side=Side.SELL,
                            price=bid.price,
                            size=max(self.order_size, book.min_order_size),
                            edge=edge,
                            strategy=self.name,
                            reason=f"fair={fair} bid={bid.price} outcome={token.outcome}",
                        )
                    )
        return intents

