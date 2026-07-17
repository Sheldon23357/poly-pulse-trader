from __future__ import annotations

from polymarket_trader.config import AppConfig
from polymarket_trader.execution.base import Broker
from polymarket_trader.execution.live_clob import LiveClobBroker
from polymarket_trader.execution.paper import PaperBroker
from polymarket_trader.models import Portfolio


def build_broker(config: AppConfig, portfolio: Portfolio | None = None) -> Broker:
    portfolio = portfolio or Portfolio()
    if config.mode == "paper":
        return PaperBroker(portfolio=portfolio)
    return LiveClobBroker.from_config(config, portfolio=portfolio)

