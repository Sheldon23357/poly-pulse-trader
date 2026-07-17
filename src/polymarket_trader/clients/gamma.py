from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from typing import Any

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

from polymarket_trader.models import MarketSnapshot, OutcomeToken


def _loads_jsonish(value: Any, fallback: list[Any]) -> list[Any]:
    if value is None:
        return fallback
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return fallback
        return parsed if isinstance(parsed, list) else fallback
    return fallback


def _decimal_or_none(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    return Decimal(str(value))


def _datetime_or_none(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _bool(value: Any) -> bool:
    if isinstance(value, str):
        return value.lower() == "true"
    return bool(value)


class GammaClient:
    def __init__(self, base_url: str, timeout_seconds: float = 15) -> None:
        self._client = httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_seconds)

    def close(self) -> None:
        self._client.close()

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=0.25, max=2))
    def discover_markets(
        self,
        *,
        limit: int = 20,
        search: str = "",
        min_liquidity: Decimal = Decimal("0"),
        require_accepting_orders: bool = True,
        include_tags: bool = True,
        tag_filters: tuple[tuple[int, bool], ...] = (),
    ) -> list[MarketSnapshot]:
        params: dict[str, Any] = {
            "active": "true",
            "closed": "false",
            "limit": limit,
            "order": "createdAt",
            "ascending": "false",
        }
        if include_tags:
            params["include_tag"] = "true"
        if search:
            params["q"] = search
        if tag_filters:
            items_by_id: dict[str, dict[str, Any]] = {}

            def fetch_tag_filter(tag_filter: tuple[int, bool]) -> list[dict[str, Any]]:
                tag_id, include_related_tags = tag_filter
                tag_params = {
                    **params,
                    "tag_id": tag_id,
                    "related_tags": str(include_related_tags).lower(),
                }
                return self._fetch_event_markets(tag_params)

            workers = min(8, len(tag_filters))
            with ThreadPoolExecutor(max_workers=workers) as executor:
                tag_results = executor.map(fetch_tag_filter, tag_filters)
                for tag_items in tag_results:
                    for item in tag_items:
                        items_by_id[str(item.get("id", ""))] = item
            items = list(items_by_id.values())
        else:
            items = self._fetch_items(params)

        markets = [self._parse_market(item) for item in items]
        filtered = [market for market in markets if market.liquidity >= min_liquidity]
        if require_accepting_orders:
            filtered = [market for market in filtered if market.accepting_orders]
        return sorted(
            filtered,
            key=lambda market: market.created_at.timestamp() if market.created_at else float("-inf"),
            reverse=True,
        )[:limit]

    def _fetch_items(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        response = self._client.get("/markets", params=params)
        response.raise_for_status()
        payload = response.json()
        items = payload if isinstance(payload, list) else payload.get("value", payload.get("data", []))
        return [item for item in items if isinstance(item, dict)]

    def _fetch_event_markets(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        response = self._client.get("/events", params=params)
        response.raise_for_status()
        payload = response.json()
        events = payload if isinstance(payload, list) else payload.get("value", payload.get("data", []))
        markets: list[dict[str, Any]] = []
        for event in events:
            if not isinstance(event, dict):
                continue
            event_tags = event.get("tags", [])
            for market in event.get("markets", []):
                if not isinstance(market, dict):
                    continue
                enriched_market = {**market}
                enriched_market.setdefault("tags", event_tags)
                enriched_market["eventId"] = event.get("id")
                enriched_market["eventTitle"] = event.get("title")
                markets.append(enriched_market)
        return markets

    def _parse_market(self, item: dict[str, Any]) -> MarketSnapshot:
        outcomes = _loads_jsonish(item.get("outcomes"), [])
        token_ids = _loads_jsonish(item.get("clobTokenIds"), [])
        prices = _loads_jsonish(item.get("outcomePrices"), [])
        tokens: list[OutcomeToken] = []
        for index, token_id in enumerate(token_ids):
            outcome = str(outcomes[index]) if index < len(outcomes) else f"outcome_{index}"
            price = _decimal_or_none(prices[index]) if index < len(prices) else None
            tokens.append(OutcomeToken(outcome=outcome, token_id=str(token_id), price=price))

        return MarketSnapshot(
            id=str(item.get("id", "")),
            condition_id=str(item.get("conditionId", "")),
            slug=str(item.get("slug", "")),
            question=str(item.get("question", "")),
            active=_bool(item.get("active", False)),
            closed=_bool(item.get("closed", False)),
            accepting_orders=_bool(item.get("acceptingOrders", False)),
            enable_order_book=_bool(item.get("enableOrderBook", False)),
            restricted=_bool(item.get("restricted", False)),
            created_at=_datetime_or_none(item.get("createdAt")),
            start_date=_datetime_or_none(item.get("startDate")),
            end_date=_datetime_or_none(item.get("endDate")),
            description=str(item.get("description", "") or ""),
            resolution_source=(
                str(item["resolutionSource"]) if item.get("resolutionSource") else None
            ),
            liquidity=Decimal(str(item.get("liquidityNum", item.get("liquidity", "0")) or "0")),
            volume=Decimal(str(item.get("volumeNum", item.get("volume", "0")) or "0")),
            best_bid=_decimal_or_none(item.get("bestBid")),
            best_ask=_decimal_or_none(item.get("bestAsk")),
            spread=_decimal_or_none(item.get("spread")),
            min_order_size=Decimal(str(item.get("orderMinSize", "5") or "5")),
            tick_size=Decimal(str(item.get("orderPriceMinTickSize", "0.01") or "0.01")),
            tokens=tuple(tokens),
            raw=item,
        )
