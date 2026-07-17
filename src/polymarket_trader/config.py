from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, get_args, get_origin, get_type_hints

import yaml


@dataclass(frozen=True)
class ApiConfig:
    gamma_base_url: str = "https://gamma-api.polymarket.com"
    clob_base_url: str = "https://clob.polymarket.com"
    timeout_seconds: float = 15


@dataclass(frozen=True)
class MarketFilterConfig:
    search: str = ""
    limit: int = 10
    candidate_fetch_multiplier: int = 10
    min_liquidity: Decimal = Decimal("1000")
    require_accepting_orders: bool = True
    core_tag_ids: tuple[int, ...] = (
        1396,  # International affairs
        933,  # Federal government
        757,  # Legal cases
        458,  # Legislation
        238,  # Regulation
        129,  # Federal Reserve
        225,  # Economics
        702,  # Inflation
        370,  # GDP
        131,  # Interest rates
        993,  # Jobs
        102000,  # Macro Indicators
        101800,  # Economic Policy
    )
    triage_tag_ids: tuple[int, ...] = (
        2,  # Politics
        144,  # Elections
        100265,  # Geopolitics
        101794,  # Foreign Policy
        102620,  # Sanctions
    )
    core_include_related_tags: bool = False
    triage_include_related_tags: bool = True

    @property
    def tag_filters(self) -> tuple[tuple[int, bool], ...]:
        return (
            *((tag_id, self.core_include_related_tags) for tag_id in self.core_tag_ids),
            *((tag_id, self.triage_include_related_tags) for tag_id in self.triage_tag_ids),
        )


@dataclass(frozen=True)
class ClassifierConfig:
    enabled: bool = True
    min_age_minutes: int = 10
    max_age_hours: int = 48
    max_spread: Decimal = Decimal("0.04")
    min_top_of_book_usdc: Decimal = Decimal("50")
    require_resolution_source: bool = False
    excluded_tag_labels: tuple[str, ...] = (
        "mentions",
        "tweet markets",
        "culture",
        "celebrity",
        "awards",
    )
    excluded_title_patterns: tuple[str, ...] = (
        r"\b(?:post|posts|tweet|tweets|headline|headlines)\b",
        r"\bpraise\b",
    )


@dataclass(frozen=True)
class RiskConfig:
    max_order_usdc: Decimal = Decimal("10")
    max_position_usdc: Decimal = Decimal("50")
    max_daily_loss_usdc: Decimal = Decimal("25")
    min_edge: Decimal = Decimal("0.03")
    max_spread: Decimal = Decimal("0.08")
    max_orders_per_cycle: int = 3
    allow_live_trading: bool = False


@dataclass(frozen=True)
class StrategyConfig:
    name: str = "threshold"
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class LiveConfig:
    chain_id: int = 137
    host: str = "https://clob.polymarket.com"
    private_key_env: str = "POLYMARKET_PRIVATE_KEY"
    funder_address_env: str = "POLYMARKET_FUNDER_ADDRESS"
    signature_type_env: str = "POLYMARKET_SIGNATURE_TYPE"


@dataclass(frozen=True)
class AppConfig:
    mode: str = "paper"
    api: ApiConfig = field(default_factory=ApiConfig)
    market_filter: MarketFilterConfig = field(default_factory=MarketFilterConfig)
    classifier: ClassifierConfig = field(default_factory=ClassifierConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    strategy: StrategyConfig = field(default_factory=StrategyConfig)
    live: LiveConfig = field(default_factory=LiveConfig)


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value))


def _build_dataclass(cls: type, data: dict[str, Any] | None):
    data = data or {}
    kwargs: dict[str, Any] = {}
    type_hints = get_type_hints(cls)
    for name, field_info in cls.__dataclass_fields__.items():  # type: ignore[attr-defined]
        if name not in data:
            continue
        value = data[name]
        field_type = type_hints.get(name, field_info.type)
        if field_type is Decimal:
            value = _decimal(value)
        elif get_origin(field_type) is tuple:
            item_type = get_args(field_type)[0]
            value = tuple(item_type(item) for item in value)
        kwargs[name] = value
    return cls(**kwargs)


def load_config(path: str | Path) -> AppConfig:
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    mode = str(raw.get("mode", "paper")).lower()
    if mode not in {"paper", "live"}:
        raise ValueError("mode must be either 'paper' or 'live'")

    return AppConfig(
        mode=mode,
        api=_build_dataclass(ApiConfig, raw.get("api")),
        market_filter=_build_dataclass(MarketFilterConfig, raw.get("market_filter")),
        classifier=_build_dataclass(ClassifierConfig, raw.get("classifier")),
        risk=_build_dataclass(RiskConfig, raw.get("risk")),
        strategy=_build_dataclass(StrategyConfig, raw.get("strategy")),
        live=_build_dataclass(LiveConfig, raw.get("live")),
    )
