"""Pure decision rules for 5-minute crypto Up/Down markets.

The live bridge owns IO and execution.  Keeping the rules here makes the
high-risk parts of the strategy deterministic and independently testable.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Literal


Outcome = Literal["UP", "DOWN"]


@dataclass(frozen=True)
class SideQuote:
    outcome: Outcome
    token_id: str
    best_bid: Decimal
    best_ask: Decimal
    ask_shares: Decimal

    @property
    def spread(self) -> Decimal:
        return self.best_ask - self.best_bid


@dataclass(frozen=True)
class CryptoMarket:
    asset: str
    remaining_seconds: int
    up: SideQuote
    down: SideQuote
    interval: str = "5m"
    oracle_direction: Outcome | None = None
    oracle_source: str = "unavailable"

    def side(self, outcome: Outcome) -> SideQuote:
        return self.up if outcome == "UP" else self.down


@dataclass(frozen=True)
class TailSettings:
    entry_remaining_min: int = 10
    entry_remaining_max: int = 50
    favorite_ask_min: Decimal = Decimal("0.97")
    favorite_ask_max: Decimal = Decimal("0.99")
    max_spread: Decimal = Decimal("0.03")
    min_ask_shares: Decimal = Decimal("5")
    peer_confirmation_bid: Decimal = Decimal("0.90")
    box_pair_sum_max: Decimal = Decimal("0.985")
    fees_buffer: Decimal = Decimal("0.003")


@dataclass(frozen=True)
class ReplicaBoxSettings:
    """Rules inferred from verified, near-simultaneous two-leg account fills.

    This deliberately captures only the observable, bounded-risk component of
    the public account's activity. It does not infer or copy its unobservable
    directional inventory rules.
    """

    min_remaining_seconds: int = 20
    max_pair_cost: Decimal = Decimal("0.95")
    fees_buffer: Decimal = Decimal("0.003")
    min_ask_shares: Decimal = Decimal("2")


@dataclass(frozen=True)
class EntryDecision:
    asset: str
    outcome: Outcome
    token_id: str
    price: Decimal
    reason: str
    boxed: bool = False
    opposite_token_id: str | None = None
    opposite_price: Decimal | None = None


def favorite(market: CryptoMarket, settings: TailSettings) -> SideQuote | None:
    candidates = [
        quote
        for quote in (market.up, market.down)
        if settings.favorite_ask_min <= quote.best_ask <= settings.favorite_ask_max
        and quote.spread <= settings.max_spread
        and quote.ask_shares >= settings.min_ask_shares
    ]
    return max(candidates, key=lambda quote: quote.best_ask) if candidates else None


def boxed_pair(market: CryptoMarket, shares: Decimal, settings: TailSettings) -> EntryDecision | None:
    """Return a fully funded pair only when its payout remains positive after buffer."""
    if shares <= 0:
        return None
    pair_cost = market.up.best_ask + market.down.best_ask
    enough_depth = market.up.ask_shares >= shares and market.down.ask_shares >= shares
    if not enough_depth or pair_cost + settings.fees_buffer >= settings.box_pair_sum_max:
        return None
    first = market.up if market.up.best_ask >= market.down.best_ask else market.down
    second = market.down if first.outcome == "UP" else market.up
    return EntryDecision(
        asset=market.asset,
        outcome=first.outcome,
        token_id=first.token_id,
        price=first.best_ask,
        opposite_token_id=second.token_id,
        opposite_price=second.best_ask,
        boxed=True,
        reason=f"boxed pair {pair_cost:.3f} + buffer {settings.fees_buffer:.3f} < {settings.box_pair_sum_max:.3f}",
    )


def replica_boxed_pair(
    market: CryptoMarket,
    shares: Decimal,
    settings: ReplicaBoxSettings,
) -> EntryDecision | None:
    """Find the conservative paired-leg component of the public account.

    The two outcomes pay exactly one USDC in aggregate at resolution. A pair
    is eligible only when both live asks can cover the *same* share count and
    the all-in pair cost stays under the account-derived threshold.
    """
    if market.remaining_seconds < settings.min_remaining_seconds or shares <= 0:
        return None
    pair_cost = market.up.best_ask + market.down.best_ask
    enough_depth = (
        market.up.ask_shares >= max(shares, settings.min_ask_shares)
        and market.down.ask_shares >= max(shares, settings.min_ask_shares)
    )
    if not enough_depth or pair_cost + settings.fees_buffer >= settings.max_pair_cost:
        return None
    first = market.up if market.up.best_ask >= market.down.best_ask else market.down
    second = market.down if first.outcome == "UP" else market.up
    return EntryDecision(
        asset=market.asset,
        outcome=first.outcome,
        token_id=first.token_id,
        price=first.best_ask,
        opposite_token_id=second.token_id,
        opposite_price=second.best_ask,
        boxed=True,
        reason=(
            f"replica pair {pair_cost:.3f} + buffer {settings.fees_buffer:.3f} "
            f"< {settings.max_pair_cost:.3f}"
        ),
    )


def confirmed_tail_entry(
    market: CryptoMarket,
    peer: CryptoMarket | None,
    settings: TailSettings,
) -> EntryDecision | None:
    """Dexters-style direction gate plus Trum3it-style late price window.

    ``oracle_direction`` must come from the same resolution source to be used
    for live trading. A proxy feed can still be observed in paper mode.
    """
    if not settings.entry_remaining_min <= market.remaining_seconds <= settings.entry_remaining_max:
        return None
    side = favorite(market, settings)
    if side is None or market.oracle_direction != side.outcome:
        return None
    if peer is None or peer.side(side.outcome).best_bid < settings.peer_confirmation_bid:
        return None
    return EntryDecision(
        asset=market.asset,
        outcome=side.outcome,
        token_id=side.token_id,
        price=side.best_ask,
        reason=(
            f"{market.oracle_source}={side.outcome}, {peer.asset} {side.outcome} bid "
            f"{peer.side(side.outcome).best_bid:.3f}, ask {side.best_ask:.3f}"
        ),
    )
