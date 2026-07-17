from __future__ import annotations

from decimal import Decimal
from typing import Any

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

from polymarket_trader.models import BookLevel, OrderBook


class OrderBookClient:
    def __init__(self, base_url: str, timeout_seconds: float = 15) -> None:
        self._client = httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_seconds)

    def close(self) -> None:
        self._client.close()

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=0.25, max=2))
    def get_order_book(self, token_id: str) -> OrderBook:
        response = self._client.get("/book", params={"token_id": token_id})
        response.raise_for_status()
        payload = response.json()
        return self._parse_book(token_id, payload)

    def _parse_book(self, token_id: str, payload: dict[str, Any]) -> OrderBook:
        bids = tuple(
            sorted(
                (
                    BookLevel(price=Decimal(str(level["price"])), size=Decimal(str(level["size"])))
                    for level in payload.get("bids", [])
                ),
                key=lambda level: level.price,
                reverse=True,
            )
        )
        asks = tuple(
            sorted(
                (
                    BookLevel(price=Decimal(str(level["price"])), size=Decimal(str(level["size"])))
                    for level in payload.get("asks", [])
                ),
                key=lambda level: level.price,
            )
        )
        last_trade = payload.get("last_trade_price")
        return OrderBook(
            token_id=str(payload.get("asset_id", token_id)),
            market=str(payload.get("market", "")),
            bids=bids,
            asks=asks,
            min_order_size=Decimal(str(payload.get("min_order_size", "5") or "5")),
            tick_size=Decimal(str(payload.get("tick_size", "0.01") or "0.01")),
            last_trade_price=Decimal(str(last_trade)) if last_trade not in (None, "") else None,
        )

