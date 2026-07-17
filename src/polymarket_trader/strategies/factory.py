from __future__ import annotations

from polymarket_trader.config import StrategyConfig
from polymarket_trader.strategies.base import Strategy
from polymarket_trader.strategies.threshold import ThresholdStrategy


def build_strategy(config: StrategyConfig) -> Strategy:
    if config.name == "threshold":
        return ThresholdStrategy.from_config(config.params)
    raise ValueError(f"Unknown strategy: {config.name}")

