from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from polymarket_trader.classification import MarketClassifier
from polymarket_trader.clients import GammaClient, OrderBookClient
from polymarket_trader.execution.base import Broker
from polymarket_trader.models import MarketSnapshot, OrderBook, OrderReceipt
from polymarket_trader.risk import RiskManager
from polymarket_trader.strategies.base import Strategy


@dataclass(frozen=True)
class EngineReport:
    markets_seen: int
    markets_eligible: int
    intents_seen: int
    orders_submitted: int
    receipts: tuple[OrderReceipt, ...]
    rejections: tuple[str, ...]


class TradingEngine:
    def __init__(
        self,
        *,
        gamma: GammaClient,
        books: OrderBookClient,
        strategy: Strategy,
        risk: RiskManager,
        broker: Broker,
        classifier: MarketClassifier,
    ) -> None:
        self.gamma = gamma
        self.books = books
        self.strategy = strategy
        self.risk = risk
        self.broker = broker
        self.classifier = classifier

    def run_once(
        self,
        *,
        limit: int,
        candidate_fetch_multiplier: int,
        search: str,
        min_liquidity,
        require_accepting_orders: bool,
        tag_filters: tuple[tuple[int, bool], ...],
    ) -> EngineReport:
        markets = self.gamma.discover_markets(
            limit=limit * candidate_fetch_multiplier,
            search=search,
            min_liquidity=min_liquidity,
            require_accepting_orders=require_accepting_orders,
            tag_filters=tag_filters,
        )
        return self.process_markets(markets)

    def process_markets(self, markets: Iterable[MarketSnapshot]) -> EngineReport:
        intents_seen = 0
        approved_this_cycle = 0
        markets_eligible = 0
        receipts: list[OrderReceipt] = []
        rejections: list[str] = []
        markets_list = list(markets)

        for market in markets_list:
            classification = self.classifier.classify(market)
            if not classification.eligible_for_research:
                rejections.append(
                    f"{market.slug}: {classification.category.value}: {'; '.join(classification.reasons)}"
                )
                continue
            if any("eligibility check" in reason for reason in classification.reasons):
                rejections.append(
                    f"{market.slug}: {classification.category.value}: {'; '.join(classification.reasons)}"
                )
                continue
            book_by_token: dict[str, OrderBook] = {}
            for token in market.tokens:
                try:
                    book_by_token[token.token_id] = self.books.get_order_book(token.token_id)
                except Exception as exc:  # noqa: BLE001
                    rejections.append(f"{market.slug}:{token.outcome}: book error: {exc}")

            classification = self.classifier.assess_execution(classification, book_by_token)
            if not classification.executable:
                rejections.append(
                    f"{market.slug}: {classification.category.value}: {'; '.join(classification.reasons)}"
                )
                continue
            markets_eligible += 1

            intents = self.strategy.generate(market, book_by_token, self.broker.portfolio)
            intents_seen += len(intents)
            for intent in intents:
                book = book_by_token.get(intent.token_id)
                decision = self.risk.check(
                    intent,
                    book=book,
                    portfolio=self.broker.portfolio,
                    orders_approved_this_cycle=approved_this_cycle,
                )
                if not decision.approved:
                    rejections.append(f"{intent.market_slug}:{intent.token_id}: {decision.reason}")
                    continue
                receipt = self.broker.place_limit_order(intent, book)
                receipts.append(receipt)
                approved_this_cycle += 1

        return EngineReport(
            markets_seen=len(markets_list),
            markets_eligible=markets_eligible,
            intents_seen=intents_seen,
            orders_submitted=len(receipts),
            receipts=tuple(receipts),
            rejections=tuple(rejections),
        )
