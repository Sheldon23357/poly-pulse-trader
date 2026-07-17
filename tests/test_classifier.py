from datetime import UTC, datetime, timedelta
from decimal import Decimal

from polymarket_trader.classification import MarketCategory, MarketClassifier
from polymarket_trader.config import ClassifierConfig
from polymarket_trader.models import BookLevel, MarketSnapshot, OrderBook, OutcomeToken


NOW = datetime(2026, 7, 13, 12, 0, tzinfo=UTC)


def make_market(
    question: str,
    *,
    description: str = "Resolves according to an official source.",
    outcomes: tuple[str, ...] = ("Yes", "No"),
) -> MarketSnapshot:
    tokens = tuple(
        OutcomeToken(outcome=outcome, token_id=f"token_{index}")
        for index, outcome in enumerate(outcomes)
    )
    return MarketSnapshot(
        id="1",
        condition_id="0xabc",
        slug="test-market",
        question=question,
        active=True,
        closed=False,
        accepting_orders=True,
        enable_order_book=True,
        restricted=False,
        created_at=NOW - timedelta(minutes=30),
        start_date=NOW - timedelta(minutes=30),
        end_date=NOW + timedelta(days=30),
        description=description,
        resolution_source="https://example.com/official",
        liquidity=Decimal("1000"),
        volume=Decimal("0"),
        best_bid=Decimal("0.49"),
        best_ask=Decimal("0.51"),
        spread=Decimal("0.02"),
        min_order_size=Decimal("5"),
        tick_size=Decimal("0.01"),
        tokens=tokens,
        raw={},
    )


def make_book() -> OrderBook:
    return OrderBook(
        token_id="token_0",
        market="0xabc",
        bids=(BookLevel(Decimal("0.49"), Decimal("200")),),
        asks=(BookLevel(Decimal("0.51"), Decimal("200")),),
        min_order_size=Decimal("5"),
        tick_size=Decimal("0.01"),
    )


def test_classifier_rejects_short_horizon_crypto_market():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(make_market("Bitcoin Up or Down - July 14, 7:45AM-7:50AM ET"))

    assert result.category is MarketCategory.CRYPTO_SHORT_TERM
    assert not result.eligible_for_research


def test_classifier_separates_crypto_price_thresholds():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(make_market("Ethereum above 1,700 on July 13, 9AM ET?"))

    assert result.category is MarketCategory.CRYPTO_PRICE_THRESHOLD
    assert not result.eligible_for_research


def test_classifier_rejects_non_crypto_financial_up_down_market():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(make_market("WTI Crude Oil (WTI) Up or Down on July 14?"))

    assert result.category is MarketCategory.FINANCIAL_SHORT_TERM
    assert not result.eligible_for_research


def test_classifier_rejects_non_crypto_financial_price_threshold_market():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(make_market("WTI Crude Oil closes above $69 on July 14?"))

    assert result.category is MarketCategory.FINANCIAL_SHORT_TERM
    assert not result.eligible_for_research


def test_classifier_requires_executable_order_book_for_event_market():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    preliminary = classifier.classify(make_market("Will the agency publish the report before August 1?"))
    result = classifier.assess_execution(preliminary, {"token_0": make_book()})

    assert preliminary.eligible_for_research
    assert not preliminary.executable
    assert result.eligible


def test_classifier_rejects_multi_outcome_market():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(
        make_market("Who will win the election?", outcomes=("A", "B", "C"))
    )

    assert result.category is MarketCategory.MULTI_OUTCOME
    assert not result.eligible_for_research


def test_classifier_rejects_negative_risk_market_family():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    market = make_market("Will Candidate A win the nomination?")
    market = MarketSnapshot(**{**market.__dict__, "raw": {"negRisk": True}})

    result = classifier.classify(market)

    assert result.category is MarketCategory.MULTI_OUTCOME
    assert not result.eligible_for_research


def test_classifier_rejects_blacklisted_topic_tag():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    market = make_market("What will the White House post this week?")
    market = MarketSnapshot(**{**market.__dict__, "raw": {"tags": [{"label": "Tweet Markets"}]}})

    result = classifier.classify(market)

    assert result.category is MarketCategory.SOCIAL_MONITORING
    assert not result.eligible_for_research


def test_classifier_rejects_social_title_without_tags():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    result = classifier.classify(make_market("What will the NYT front-page headline say?"))

    assert result.category is MarketCategory.SOCIAL_MONITORING
    assert not result.eligible_for_research


def test_classifier_keeps_restricted_market_in_research_but_not_execution():
    classifier = MarketClassifier(ClassifierConfig(), now=NOW)
    market = make_market("Will the agency publish the report before August 1?")
    market = MarketSnapshot(**{**market.__dict__, "restricted": True})

    result = classifier.classify(market)

    assert result.eligible_for_research
    assert not result.executable
