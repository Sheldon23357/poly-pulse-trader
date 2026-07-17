"""Deterministic trading rules for 5-minute crypto markets."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN
import math


@dataclass(frozen=True)
class Variant:
    key: str
    min_open_move_bps: Decimal
    min_15s_momentum_bps: Decimal
    entry_elapsed_min: int
    entry_elapsed_max: int
    min_entry_price: Decimal
    max_entry_price: Decimal
    max_spread: Decimal
    depth_multiplier: Decimal


@dataclass(frozen=True)
class MomentumFeatures:
    move_from_open_bps: Decimal
    move_15s_bps: Decimal
    elapsed_seconds: int
    implied_price: Decimal
    spread: Decimal
    ask_depth: Decimal
    required_depth: Decimal


@dataclass(frozen=True)
class TailLotteryVariant:
    key: str
    remaining_min: int
    remaining_max: int
    min_reversal_momentum_bps: Decimal
    max_distance_from_open_bps: Decimal
    min_entry_price: Decimal
    max_entry_price: Decimal
    max_spread: Decimal
    depth_multiplier: Decimal
    max_notional: Decimal


@dataclass(frozen=True)
class TailLotteryFeatures:
    move_from_open_bps: Decimal
    move_15s_bps: Decimal
    remaining_seconds: int
    implied_price: Decimal
    spread: Decimal
    ask_depth: Decimal
    required_depth: Decimal


@dataclass(frozen=True)
class DexterVariant:
    key: str
    min_confidence: Decimal
    min_edge: Decimal
    entry_elapsed_min: int
    exit_remaining_min: int
    min_entry_price: Decimal
    max_entry_price: Decimal
    max_spread: Decimal
    depth_multiplier: Decimal
    max_buys_per_side: int
    price_buffer: Decimal


@dataclass(frozen=True)
class DexterFeatures:
    move_from_open_bps: Decimal
    move_15s_bps: Decimal
    move_60s_bps: Decimal
    move_180s_bps: Decimal
    volatility_bps: Decimal
    elapsed_seconds: int
    remaining_seconds: int
    implied_price: Decimal
    spread: Decimal
    ask_depth: Decimal
    required_depth: Decimal
    model_up_probability: Decimal | None = None
    model_sample_count: int = 0


STRATEGY = Variant(
    key="open-line-2-1-60-210-64",
    min_open_move_bps=Decimal("2"),
    min_15s_momentum_bps=Decimal("1"),
    entry_elapsed_min=60,
    entry_elapsed_max=210,
    min_entry_price=Decimal("0.50"),
    max_entry_price=Decimal("0.64"),
    max_spread=Decimal("0.02"),
    depth_multiplier=Decimal("3"),
)

TAIL_STRATEGY = TailLotteryVariant(
    key="tail-lottery-30-1-5-2-12",
    remaining_min=5,
    remaining_max=30,
    min_reversal_momentum_bps=Decimal("2"),
    max_distance_from_open_bps=Decimal("12"),
    min_entry_price=Decimal("0.01"),
    max_entry_price=Decimal("0.05"),
    max_spread=Decimal("0.03"),
    depth_multiplier=Decimal("1"),
    max_notional=Decimal("1"),
)

DEXTER_STRATEGY = DexterVariant(
    key="binance-target-dynamic-70-58-lag-ev-blindtail",
    min_confidence=Decimal("0.58"),
    min_edge=Decimal("0.03"),
    entry_elapsed_min=20,
    exit_remaining_min=8,
    min_entry_price=Decimal("0.50"),
    max_entry_price=Decimal("0.97"),
    max_spread=Decimal("0.04"),
    depth_multiplier=Decimal("1.1"),
    max_buys_per_side=2,
    price_buffer=Decimal("0.03"),
)

# Retained as a one-item tuple for database and dashboard compatibility.
VARIANTS = (STRATEGY,)


def target_probability(distance_from_target_bps: Decimal, remaining_seconds: int) -> tuple[Decimal, Decimal]:
    """Return prior UP/DOWN probabilities from target distance and time to settlement."""
    remaining = max(1, min(300, int(remaining_seconds)))
    distance = max(-300.0, min(300.0, float(distance_from_target_bps)))
    time_scale = max(0.9, 2.7 + remaining * 0.035)
    if remaining <= 120:
        time_scale *= 0.75
    if remaining <= 60:
        time_scale *= 0.70
    z = max(-40.0, min(40.0, distance / time_scale))
    up_probability = 1.0 / (1.0 + math.exp(-z))
    up = Decimal(str(round(min(0.98, max(0.02, up_probability)), 6)))
    return up, Decimal("1") - up


def dexter_required_confidence(remaining_seconds: int, variant: DexterVariant = DEXTER_STRATEGY) -> Decimal:
    """Use historical validation to require higher confidence near settlement and very early."""
    if remaining_seconds <= 120:
        return Decimal("0.70")
    if remaining_seconds <= 240:
        return Decimal("0.58")
    return Decimal("0.70")


def dexter_prediction(features: DexterFeatures) -> tuple[str, Decimal]:
    """Predict the 5m direction primarily from calibrated target-distance probability."""
    if features.model_up_probability is not None:
        up_probability = max(Decimal("0.05"), min(Decimal("0.95"), features.model_up_probability))
        direction = "UP" if up_probability >= Decimal("0.50") else "DOWN"
        return direction, max(up_probability, Decimal("1") - up_probability)

    target_distance = features.move_from_open_bps
    prior_up, _prior_down = target_probability(target_distance, features.remaining_seconds)
    prior_confidence = max(prior_up, Decimal("1") - prior_up)
    score = (
        target_distance * Decimal("0.78")
        + features.move_15s_bps * Decimal("0.12")
        + features.move_60s_bps * Decimal("0.08")
        + features.move_180s_bps * Decimal("0.02")
    )
    direction = "UP" if score >= 0 else "DOWN"
    if abs(target_distance) < Decimal("0.8"):
        return direction, Decimal("0.50")
    strength = min(Decimal("0.38"), abs(target_distance) / Decimal("70"))
    momentum_aligned = (
        target_distance * features.move_15s_bps >= 0
        and target_distance * features.move_60s_bps >= 0
    )
    momentum_adjustment = Decimal("0.03") if momentum_aligned else Decimal("-0.03")
    volatility_penalty = min(Decimal("0.06"), features.volatility_bps / Decimal("260"))
    confidence = max(
        Decimal("0.50"),
        min(
            Decimal("0.90"),
            (prior_confidence * Decimal("0.70"))
            + ((Decimal("0.50") + strength + momentum_adjustment - volatility_penalty) * Decimal("0.30")),
        ),
    )
    if features.remaining_seconds <= 120:
        confidence = min(confidence, Decimal("0.69"))
    return direction, confidence


def dexter_edge(features: DexterFeatures) -> Decimal:
    """Return model edge over the currently buyable price for the predicted side."""
    _direction, confidence = dexter_prediction(features)
    return confidence - features.implied_price


def should_enter_dexter(features: DexterFeatures, variant: DexterVariant = DEXTER_STRATEGY) -> bool:
    """Accept a predicted side when momentum confidence and liquidity agree."""
    _direction, confidence = dexter_prediction(features)
    return (
        variant.entry_elapsed_min <= features.elapsed_seconds
        and features.remaining_seconds >= variant.exit_remaining_min
        and confidence >= dexter_required_confidence(features.remaining_seconds, variant)
        and dexter_edge(features) >= variant.min_edge
        and variant.min_entry_price <= features.implied_price <= variant.max_entry_price
        and Decimal("0") <= features.spread <= variant.max_spread
        and features.ask_depth >= features.required_depth
    )


def scan_sleeve(remaining_seconds: int, duration_seconds: int = 300) -> str | None:
    """Return the active strategy sleeve, or None outside both entry windows."""
    elapsed_seconds = duration_seconds - remaining_seconds
    if STRATEGY.entry_elapsed_min <= elapsed_seconds <= STRATEGY.entry_elapsed_max:
        return "open_line"
    if TAIL_STRATEGY.remaining_min <= remaining_seconds <= TAIL_STRATEGY.remaining_max:
        return "tail_lottery"
    return None


def next_scan_delay(remaining_seconds: int, duration_seconds: int = 300) -> int:
    """Sleep cadence in-window, or time to the next entry-window boundary."""
    sleeve = scan_sleeve(remaining_seconds, duration_seconds)
    if sleeve == "open_line":
        return 5
    if sleeve == "tail_lottery":
        return 1
    main_window_starts_at = duration_seconds - STRATEGY.entry_elapsed_min
    main_window_ends_at = duration_seconds - STRATEGY.entry_elapsed_max
    if remaining_seconds > main_window_starts_at:
        return max(1, remaining_seconds - main_window_starts_at)
    if remaining_seconds > TAIL_STRATEGY.remaining_max:
        return max(1, remaining_seconds - TAIL_STRATEGY.remaining_max)
    if remaining_seconds < TAIL_STRATEGY.remaining_min:
        return max(1, remaining_seconds + STRATEGY.entry_elapsed_min)
    return max(1, main_window_ends_at - remaining_seconds)


def should_enter(features: MomentumFeatures, variant: Variant = STRATEGY) -> bool:
    """Accept only a liquid, aligned open-line continuation signal."""
    aligned = features.move_from_open_bps * features.move_15s_bps > 0
    return (
        variant.entry_elapsed_min <= features.elapsed_seconds <= variant.entry_elapsed_max
        and abs(features.move_from_open_bps) >= variant.min_open_move_bps
        and abs(features.move_15s_bps) >= variant.min_15s_momentum_bps
        and aligned
        and variant.min_entry_price <= features.implied_price <= variant.max_entry_price
        and Decimal("0") <= features.spread <= variant.max_spread
        and features.ask_depth >= features.required_depth
    )


def should_enter_tail(
    features: TailLotteryFeatures,
    variant: TailLotteryVariant = TAIL_STRATEGY,
) -> bool:
    """Buy a cheap tail only when a feasible late reversal points toward it."""
    reversal = features.move_from_open_bps * features.move_15s_bps < 0
    return (
        variant.remaining_min <= features.remaining_seconds <= variant.remaining_max
        and abs(features.move_from_open_bps) <= variant.max_distance_from_open_bps
        and abs(features.move_15s_bps) >= variant.min_reversal_momentum_bps
        and reversal
        and variant.min_entry_price <= features.implied_price <= variant.max_entry_price
        and Decimal("0") <= features.spread <= variant.max_spread
        and features.ask_depth >= features.required_depth
    )


def order_shares(
    notional: Decimal,
    limit_price: Decimal,
    minimum_shares: Decimal,
    minimum_notional: Decimal = Decimal("1"),
) -> Decimal:
    """Size a buy without falling below CLOB share or marketable-notional minima."""
    if notional <= 0 or limit_price <= 0:
        return Decimal("0")
    shares = (notional / limit_price).to_integral_value(rounding=ROUND_DOWN)
    shares = max(shares, minimum_shares)
    if shares * limit_price < minimum_notional:
        shares = max(
            shares,
            (minimum_notional / limit_price).to_integral_value(rounding=ROUND_CEILING),
        )
    return shares
