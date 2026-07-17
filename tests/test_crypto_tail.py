from decimal import Decimal

from polymarket_trader.crypto_tail import (
    CryptoMarket,
    ReplicaBoxSettings,
    SideQuote,
    TailSettings,
    boxed_pair,
    confirmed_tail_entry,
    replica_boxed_pair,
)


def quote(outcome: str, bid: str, ask: str, depth: str = "20") -> SideQuote:
    return SideQuote(outcome=outcome, token_id=f"{outcome}-token", best_bid=Decimal(bid), best_ask=Decimal(ask), ask_shares=Decimal(depth))  # type: ignore[arg-type]


def market(asset: str, *, remaining: int = 30, direction: str | None = "UP", up: tuple[str, str] = ("0.97", "0.98"), down: tuple[str, str] = ("0.01", "0.02")) -> CryptoMarket:
    return CryptoMarket(asset=asset, remaining_seconds=remaining, oracle_direction=direction, oracle_source="chainlink", up=quote("UP", *up), down=quote("DOWN", *down))  # type: ignore[arg-type]


def test_confirmed_tail_requires_oracle_window_and_peer_alignment() -> None:
    decision = confirmed_tail_entry(market("BTC"), market("ETH", up=("0.93", "0.94")), TailSettings())
    assert decision is not None
    assert decision.outcome == "UP"
    assert decision.price == Decimal("0.98")

    assert confirmed_tail_entry(market("BTC", direction="DOWN"), market("ETH", up=("0.93", "0.94")), TailSettings()) is None
    assert confirmed_tail_entry(market("BTC", remaining=8), market("ETH", up=("0.93", "0.94")), TailSettings()) is None
    assert confirmed_tail_entry(market("BTC"), market("ETH", up=("0.89", "0.90")), TailSettings()) is None


def test_boxed_pair_requires_positive_pair_after_fee_buffer() -> None:
    decision = boxed_pair(market("BTC", up=("0.48", "0.49"), down=("0.48", "0.49")), Decimal("5"), TailSettings())
    assert decision is not None
    assert decision.boxed is True
    assert decision.opposite_price == Decimal("0.49")

    rejected = boxed_pair(market("BTC", up=("0.49", "0.50"), down=("0.49", "0.50")), Decimal("5"), TailSettings())
    assert rejected is None


def test_replica_pair_is_stricter_and_requires_live_depth() -> None:
    decision = replica_boxed_pair(
        market("SOL", remaining=120, up=("0.46", "0.47"), down=("0.45", "0.46")),
        Decimal("2"),
        ReplicaBoxSettings(),
    )
    assert decision is not None
    assert decision.boxed is True
    assert decision.opposite_price == Decimal("0.46")

    assert replica_boxed_pair(
        market("SOL", remaining=120, up=("0.47", "0.48"), down=("0.46", "0.47")),
        Decimal("2"),
        ReplicaBoxSettings(),
    ) is None
