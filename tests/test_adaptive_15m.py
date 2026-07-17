from decimal import Decimal

from polymarket_trader.adaptive_15m import (
    DEXTER_STRATEGY,
    STRATEGY,
    TAIL_STRATEGY,
    DexterFeatures,
    MomentumFeatures,
    TailLotteryFeatures,
    dexter_edge,
    dexter_required_confidence,
    dexter_prediction,
    next_scan_delay,
    order_shares,
    scan_sleeve,
    should_enter,
    should_enter_dexter,
    should_enter_tail,
    target_probability,
)


def features(**overrides: object) -> MomentumFeatures:
    values = {
        "move_from_open_bps": Decimal("3"),
        "move_15s_bps": Decimal("1.5"),
        "elapsed_seconds": 120,
        "implied_price": Decimal("0.61"),
        "spread": Decimal("0.02"),
        "ask_depth": Decimal("30"),
        "required_depth": Decimal("24"),
    }
    values.update(overrides)
    return MomentumFeatures(**values)


def test_open_line_entry_requires_aligned_short_momentum() -> None:
    assert should_enter(features())
    assert should_enter(features(move_from_open_bps=Decimal("-3"), move_15s_bps=Decimal("-1.5")))
    assert not should_enter(features(move_15s_bps=Decimal("-1.5")))
    assert not should_enter(features(move_from_open_bps=Decimal("1.9")))
    assert not should_enter(features(move_15s_bps=Decimal("0.9")))


def test_open_line_entry_uses_the_validated_time_and_price_window() -> None:
    assert STRATEGY.entry_elapsed_min == 60
    assert STRATEGY.entry_elapsed_max == 210
    assert not should_enter(features(elapsed_seconds=59))
    assert not should_enter(features(elapsed_seconds=211))
    assert not should_enter(features(implied_price=Decimal("0.49")))
    assert not should_enter(features(implied_price=Decimal("0.65")))


def test_open_line_entry_requires_spread_and_three_times_depth() -> None:
    assert not should_enter(features(spread=Decimal("0.021")))
    assert not should_enter(features(ask_depth=Decimal("23.99")))
    assert should_enter(features(ask_depth=Decimal("24")))


def tail_features(**overrides: object) -> TailLotteryFeatures:
    values = {
        "move_from_open_bps": Decimal("-5"),
        "move_15s_bps": Decimal("2.5"),
        "remaining_seconds": 20,
        "implied_price": Decimal("0.03"),
        "spread": Decimal("0.02"),
        "ask_depth": Decimal("40"),
        "required_depth": Decimal("33"),
    }
    values.update(overrides)
    return TailLotteryFeatures(**values)


def test_tail_lottery_requires_last_30_seconds_and_low_price() -> None:
    assert should_enter_tail(tail_features())
    assert TAIL_STRATEGY.max_notional == Decimal("1")
    assert not should_enter_tail(tail_features(remaining_seconds=31))
    assert not should_enter_tail(tail_features(remaining_seconds=4))
    assert not should_enter_tail(tail_features(implied_price=Decimal("0.009")))
    assert not should_enter_tail(tail_features(implied_price=Decimal("0.051")))


def test_tail_lottery_requires_feasible_supported_reversal() -> None:
    assert not should_enter_tail(tail_features(move_15s_bps=Decimal("-2.5")))
    assert not should_enter_tail(tail_features(move_15s_bps=Decimal("1.9")))
    assert not should_enter_tail(tail_features(move_from_open_bps=Decimal("-12.1")))
    assert not should_enter_tail(tail_features(spread=Decimal("0.031")))
    assert not should_enter_tail(tail_features(ask_depth=Decimal("32.99")))


def test_order_shares_respects_marketable_one_dollar_minimum() -> None:
    assert order_shares(Decimal("1"), Decimal("0.03"), Decimal("5")) == Decimal("34")
    assert order_shares(Decimal("1"), Decimal("0.02"), Decimal("5")) == Decimal("50")
    assert order_shares(Decimal("5"), Decimal("0.64"), Decimal("2")) == Decimal("7")


def dexter_features(**overrides: object) -> DexterFeatures:
    values = {
        "move_from_open_bps": Decimal("8"),
        "move_15s_bps": Decimal("3"),
        "move_60s_bps": Decimal("7"),
        "move_180s_bps": Decimal("4"),
        "volatility_bps": Decimal("7"),
        "elapsed_seconds": 90,
        "remaining_seconds": 160,
        "implied_price": Decimal("0.62"),
        "spread": Decimal("0.02"),
        "ask_depth": Decimal("20"),
        "required_depth": Decimal("10"),
    }
    values.update(overrides)
    return DexterFeatures(**values)


def test_dexter_predictor_uses_multi_horizon_direction_and_confidence() -> None:
    direction, confidence = dexter_prediction(dexter_features())
    assert direction == "UP"
    assert confidence >= DEXTER_STRATEGY.min_confidence
    direction, confidence = dexter_prediction(dexter_features(move_from_open_bps=Decimal("-8"), move_15s_bps=Decimal("-3"), move_60s_bps=Decimal("-7"), move_180s_bps=Decimal("-4")))
    assert direction == "DOWN"
    assert confidence >= DEXTER_STRATEGY.min_confidence


def test_target_probability_uses_distance_and_remaining_time() -> None:
    early_up, early_down = target_probability(Decimal("5"), 240)
    late_up, late_down = target_probability(Decimal("5"), 20)
    negative_up, negative_down = target_probability(Decimal("-5"), 20)
    assert early_up > Decimal("0.50")
    assert late_up > early_up
    assert early_up + early_down == Decimal("1")
    assert negative_down > negative_up


def test_dexter_dynamic_confidence_thresholds_follow_remaining_time() -> None:
    assert dexter_required_confidence(260) == Decimal("0.70")
    assert dexter_required_confidence(160) == Decimal("0.58")
    assert dexter_required_confidence(60) == Decimal("0.70")


def test_dexter_entry_requires_liquid_supported_prediction() -> None:
    assert DEXTER_STRATEGY.min_edge == Decimal("0.03")
    assert should_enter_dexter(dexter_features(model_up_probability=Decimal("0.68")))
    assert dexter_edge(dexter_features(model_up_probability=Decimal("0.68"))) == Decimal("0.06")
    assert not should_enter_dexter(dexter_features(model_up_probability=Decimal("0.63"), implied_price=Decimal("0.61")))
    assert not should_enter_dexter(dexter_features(remaining_seconds=60))
    assert should_enter_dexter(dexter_features(remaining_seconds=60, model_up_probability=Decimal("0.72")))
    assert not should_enter_dexter(dexter_features(elapsed_seconds=19))
    assert not should_enter_dexter(dexter_features(remaining_seconds=7))
    assert not should_enter_dexter(dexter_features(move_from_open_bps=Decimal("0.1"), move_15s_bps=Decimal("0"), move_60s_bps=Decimal("0.1"), move_180s_bps=Decimal("0")))
    assert not should_enter_dexter(dexter_features(implied_price=Decimal("0.98")))
    assert not should_enter_dexter(dexter_features(spread=Decimal("0.041")))
    assert not should_enter_dexter(dexter_features(ask_depth=Decimal("9.99")))


def test_scan_scheduler_skips_every_outside_window_interval() -> None:
    assert scan_sleeve(300) is None
    assert scan_sleeve(241) is None
    assert scan_sleeve(240) == "open_line"
    assert scan_sleeve(90) == "open_line"
    assert scan_sleeve(89) is None
    assert scan_sleeve(31) is None
    assert scan_sleeve(30) == "tail_lottery"
    assert scan_sleeve(5) == "tail_lottery"
    assert scan_sleeve(4) is None


def test_scan_scheduler_sleeps_to_the_next_window_boundary() -> None:
    assert next_scan_delay(300) == 60
    assert next_scan_delay(241) == 1
    assert next_scan_delay(240) == 5
    assert next_scan_delay(89) == 59
    assert next_scan_delay(31) == 1
    assert next_scan_delay(30) == 1
    assert next_scan_delay(5) == 1
    assert next_scan_delay(4) == 64
