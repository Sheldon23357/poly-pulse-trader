from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from typing import Mapping

from polymarket_trader.config import ClassifierConfig
from polymarket_trader.models import MarketSnapshot, OrderBook


class MarketCategory(str, Enum):
    CRYPTO_SHORT_TERM = "crypto_short_term"
    CRYPTO_PRICE_THRESHOLD = "crypto_price_threshold"
    FINANCIAL_SHORT_TERM = "financial_short_term"
    SPORTS = "sports"
    SOCIAL_MONITORING = "social_monitoring"
    MULTI_OUTCOME = "multi_outcome"
    AMBIGUOUS = "ambiguous"
    EVENT = "event"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class MarketClassification:
    category: MarketCategory
    eligible_for_research: bool
    executable: bool
    reasons: tuple[str, ...]

    @property
    def eligible(self) -> bool:
        return self.eligible_for_research and self.executable


class MarketClassifier:
    """Reject market families where general-purpose research has no durable edge."""

    _CRYPTO = r"bitcoin|btc|ethereum|eth|solana|sol|xrp|dogecoin|doge|bnb|hyperliquid|hype"
    _SHORT_TERM = re.compile(
        rf"\b(?:{_CRYPTO})\b.*\b(?:up or down|\d+\s*(?:minute|min|hour|hr))\b",
        re.IGNORECASE,
    )
    _PRICE_THRESHOLD = re.compile(
        rf"\b(?:{_CRYPTO})\b.*\b(?:above|below|over|under|close price|candle)\b",
        re.IGNORECASE,
    )
    _FINANCIAL_PRICE_THRESHOLD = re.compile(
        r"\b(?:wti|crude oil|brent|gold|silver|s&p|nasdaq|dow|eur/usd|gbp/usd)\b"
        r".*\b(?:above|below|over|under|close price|closes)\b",
        re.IGNORECASE,
    )
    _SPORTS = re.compile(
        r"\b(?:nba|nfl|mlb|nhl|fifa|ufc|tennis|soccer|football|baseball|basketball|playoffs|"
        r"vs\.?|match|game|score)\b",
        re.IGNORECASE,
    )
    _FINANCIAL_UP_DOWN = re.compile(r"\bup or down\b", re.IGNORECASE)
    _AMBIGUOUS = re.compile(
        r"\b(?:best|worst|most popular|most successful|significant|major|meaningful|"
        r"widely considered|viral)\b",
        re.IGNORECASE,
    )

    def __init__(self, config: ClassifierConfig, *, now: datetime | None = None) -> None:
        self.config = config
        self._now = now
        self._excluded_tag_labels = {label.casefold() for label in config.excluded_tag_labels}
        self._excluded_title_patterns = tuple(
            re.compile(pattern, re.IGNORECASE) for pattern in config.excluded_title_patterns
        )

    def classify(self, market: MarketSnapshot) -> MarketClassification:
        if not self.config.enabled:
            return MarketClassification(MarketCategory.UNKNOWN, True, True, ("classifier disabled",))

        text = " ".join(
            [
                market.question,
                market.description,
                str(market.raw.get("category", "") or ""),
                self._tag_text(market),
            ]
        )
        category = MarketCategory.EVENT
        category_reasons: list[str] = []
        blocked_tag_labels = self._tag_labels(market) & self._excluded_tag_labels
        if blocked_tag_labels:
            category = MarketCategory.SOCIAL_MONITORING
            category_reasons.append(f"excluded topic tags: {', '.join(sorted(blocked_tag_labels))}")
        elif any(pattern.search(market.question) for pattern in self._excluded_title_patterns):
            category = MarketCategory.SOCIAL_MONITORING
            category_reasons.append("excluded social-monitoring or subjective title pattern")
        elif self._PRICE_THRESHOLD.search(text):
            category = MarketCategory.CRYPTO_PRICE_THRESHOLD
            category_reasons.append("crypto price-threshold market")
        elif self._SHORT_TERM.search(text):
            category = MarketCategory.CRYPTO_SHORT_TERM
            category_reasons.append("programmatic short-horizon crypto market")
        elif self._FINANCIAL_PRICE_THRESHOLD.search(text):
            category = MarketCategory.FINANCIAL_SHORT_TERM
            category_reasons.append("financial price-threshold market requires a specialist price feed")
        elif self._FINANCIAL_UP_DOWN.search(market.question):
            category = MarketCategory.FINANCIAL_SHORT_TERM
            category_reasons.append("short-horizon financial market requires a specialist price feed")
        elif self._SPORTS.search(text):
            category = MarketCategory.SPORTS
            category_reasons.append("sports market requires a specialist real-time feed")
        elif len(market.tokens) != 2 or bool(market.raw.get("negRisk", False)):
            category = MarketCategory.MULTI_OUTCOME
            category_reasons.append("market family requires joint probability modeling")
        elif self._AMBIGUOUS.search(text):
            category = MarketCategory.AMBIGUOUS
            category_reasons.append("subjective or ambiguous resolution language")

        reasons = category_reasons + self._basic_rejections(market)
        if self.config.require_resolution_source and not market.resolution_source:
            reasons.append("missing explicit resolution source")
        if reasons:
            return MarketClassification(category, False, False, tuple(reasons))
        if market.restricted:
            return MarketClassification(
                category,
                True,
                False,
                ("market metadata is restricted; execution requires an eligibility check",),
            )
        return MarketClassification(category, True, False, ("awaiting order-book check",))

    def assess_execution(
        self,
        classification: MarketClassification,
        books: Mapping[str, OrderBook],
    ) -> MarketClassification:
        if not classification.eligible_for_research:
            return classification
        if any("eligibility check" in reason for reason in classification.reasons):
            return classification
        ready_books = [book for book in books.values() if book.best_bid and book.best_ask]
        if not ready_books:
            return self._with_reason(classification, False, "no two-sided order book")

        usable_books = []
        for book in ready_books:
            assert book.best_bid is not None
            assert book.best_ask is not None
            spread = book.spread
            bid_depth = book.best_bid.price * book.best_bid.size
            ask_depth = book.best_ask.price * book.best_ask.size
            if (
                spread is not None
                and spread <= self.config.max_spread
                and bid_depth >= self.config.min_top_of_book_usdc
                and ask_depth >= self.config.min_top_of_book_usdc
            ):
                usable_books.append(book)
        if not usable_books:
            return self._with_reason(
                classification,
                False,
                "no token has acceptable spread and top-of-book depth",
            )
        return MarketClassification(
            category=classification.category,
            eligible_for_research=True,
            executable=True,
            reasons=("research candidate with an executable order book",),
        )

    def _basic_rejections(self, market: MarketSnapshot) -> list[str]:
        reasons: list[str] = []
        if not market.enable_order_book:
            reasons.append("order book is disabled")
        if market.created_at is None:
            reasons.append("missing creation timestamp")
            return reasons

        now = self._now or datetime.now(UTC)
        created_at = market.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=UTC)
        age_minutes = (now - created_at).total_seconds() / 60
        if age_minutes < self.config.min_age_minutes:
            reasons.append("market is too new for initial book formation")
        if age_minutes > self.config.max_age_hours * 60:
            reasons.append("market is outside the new-market research window")
        return reasons

    @staticmethod
    def _tag_text(market: MarketSnapshot) -> str:
        return " ".join(MarketClassifier._tag_labels(market))

    @staticmethod
    def _tag_labels(market: MarketSnapshot) -> set[str]:
        tags = market.raw.get("tags", [])
        if not isinstance(tags, list):
            return set()
        return {
            str(tag.get("label", "")).casefold()
            for tag in tags
            if isinstance(tag, dict) and tag.get("label")
        }

    @staticmethod
    def _with_reason(
        classification: MarketClassification,
        executable: bool,
        reason: str,
    ) -> MarketClassification:
        return MarketClassification(
            category=classification.category,
            eligible_for_research=classification.eligible_for_research,
            executable=executable,
            reasons=classification.reasons + (reason,),
        )
