from __future__ import annotations

import time
import os
from decimal import Decimal
from pathlib import Path

import typer
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table

from polymarket_trader.classification import MarketClassifier
from polymarket_trader.clients.auth import derive_api_credentials
from polymarket_trader.clients import GammaClient, OrderBookClient
from polymarket_trader.config import load_config
from polymarket_trader.execution import build_broker
from polymarket_trader.risk import RiskManager
from polymarket_trader.strategies import build_strategy

app = typer.Typer(help="Polymarket automated trading framework.")
console = Console()


@app.command("auth-check")
def auth_check(
    config: Path = typer.Option(Path("config.example.yaml"), help="Config path."),
) -> None:
    """Create or derive CLOB API credentials and print a redacted result."""
    load_dotenv()
    cfg = load_config(config)
    private_key = os.getenv(cfg.live.private_key_env)
    if not private_key:
        raise typer.BadParameter(f"Missing environment variable: {cfg.live.private_key_env}")

    credentials = derive_api_credentials(
        host=cfg.live.host,
        chain_id=cfg.live.chain_id,
        private_key=private_key,
    )
    console.print(
        {
            "status": "ok",
            "host": cfg.live.host,
            "chain_id": cfg.live.chain_id,
            "api_key": credentials.redacted_api_key,
            "secret": "***",
            "passphrase": "***",
        }
    )


@app.command()
def discover(
    limit: int = typer.Option(10, help="Maximum markets to fetch."),
    search: str = typer.Option("", help="Search query."),
    min_liquidity: str = typer.Option("1000", help="Minimum liquidity in USDC."),
    config: Path = typer.Option(Path("config.example.yaml"), help="Config path."),
) -> None:
    """List active markets and CLOB token IDs."""
    load_dotenv()
    cfg = load_config(config)
    client = GammaClient(cfg.api.gamma_base_url, cfg.api.timeout_seconds)
    try:
        markets = client.discover_markets(
            limit=limit * cfg.market_filter.candidate_fetch_multiplier,
            search=search,
            min_liquidity=Decimal(min_liquidity),
            require_accepting_orders=cfg.market_filter.require_accepting_orders,
            tag_filters=cfg.market_filter.tag_filters,
        )
    finally:
        client.close()

    table = Table(title="Polymarket markets")
    table.add_column("Slug")
    table.add_column("Question")
    table.add_column("Liquidity", justify="right")
    table.add_column("Tokens")
    for market in markets:
        tokens = "\n".join(f"{token.outcome}: {token.token_id}" for token in market.tokens)
        table.add_row(market.slug, market.question[:80], f"{market.liquidity:.2f}", tokens)
    console.print(table)


@app.command()
def classify(
    limit: int = typer.Option(20, help="Maximum newest markets to inspect."),
    config: Path = typer.Option(Path("config.example.yaml"), help="Config path."),
) -> None:
    """Classify newest markets and show research candidates."""
    load_dotenv()
    cfg = load_config(config)
    gamma = GammaClient(cfg.api.gamma_base_url, cfg.api.timeout_seconds)
    books = OrderBookClient(cfg.api.clob_base_url, cfg.api.timeout_seconds)
    classifier = MarketClassifier(cfg.classifier)
    try:
        markets = gamma.discover_markets(
            limit=limit * cfg.market_filter.candidate_fetch_multiplier,
            min_liquidity=Decimal("0"),
            require_accepting_orders=cfg.market_filter.require_accepting_orders,
            tag_filters=cfg.market_filter.tag_filters,
        )
        research_rows = []
        rejected_rows = []
        for market in markets:
            result = classifier.classify(market)
            if result.eligible_for_research and not any(
                "eligibility check" in reason for reason in result.reasons
            ):
                market_books = {}
                for token in market.tokens:
                    try:
                        market_books[token.token_id] = books.get_order_book(token.token_id)
                    except Exception as exc:  # noqa: BLE001
                        console.print(f"book unavailable for {market.slug}:{token.outcome}: {exc}")
                result = classifier.assess_execution(result, market_books)
            row = (
                result.category.value,
                "yes" if result.eligible_for_research else "no",
                "yes" if result.executable else "no",
                market.question[:90],
                "; ".join(result.reasons),
            )
            if result.eligible_for_research:
                research_rows.append(row)
            else:
                rejected_rows.append(row)
        table = Table(title="New market classifier")
        table.add_column("Category")
        table.add_column("Research")
        table.add_column("Executable")
        table.add_column("Question")
        table.add_column("Reason")
        for row in (research_rows or rejected_rows)[:limit]:
            table.add_row(*row)
        console.print(table)
    finally:
        gamma.close()
        books.close()


@app.command()
def quote(
    token_id: str = typer.Argument(..., help="CLOB token ID."),
    config: Path = typer.Option(Path("config.example.yaml"), help="Config path."),
) -> None:
    """Show the current CLOB top of book for a token."""
    load_dotenv()
    cfg = load_config(config)
    client = OrderBookClient(cfg.api.clob_base_url, cfg.api.timeout_seconds)
    try:
        book = client.get_order_book(token_id)
    finally:
        client.close()
    console.print(
        {
            "token_id": token_id,
            "best_bid": str(book.best_bid.price) if book.best_bid else None,
            "best_ask": str(book.best_ask.price) if book.best_ask else None,
            "spread": str(book.spread) if book.spread is not None else None,
            "min_order_size": str(book.min_order_size),
            "tick_size": str(book.tick_size),
        }
    )


@app.command()
def run(
    config: Path = typer.Option(Path("config.example.yaml"), help="Config path."),
    cycles: int = typer.Option(1, help="Number of cycles to run."),
    interval: float = typer.Option(15, help="Seconds between cycles."),
) -> None:
    """Run the trading loop."""
    load_dotenv()
    cfg = load_config(config)
    gamma = GammaClient(cfg.api.gamma_base_url, cfg.api.timeout_seconds)
    books = OrderBookClient(cfg.api.clob_base_url, cfg.api.timeout_seconds)
    strategy = build_strategy(cfg.strategy)
    risk = RiskManager(cfg.risk)
    broker = build_broker(cfg)

    from polymarket_trader.engine import TradingEngine

    engine = TradingEngine(
        gamma=gamma,
        books=books,
        strategy=strategy,
        risk=risk,
        broker=broker,
        classifier=MarketClassifier(cfg.classifier),
    )
    try:
        for cycle in range(cycles):
            report = engine.run_once(
                limit=cfg.market_filter.limit,
                candidate_fetch_multiplier=cfg.market_filter.candidate_fetch_multiplier,
                search=cfg.market_filter.search,
                min_liquidity=cfg.market_filter.min_liquidity,
                require_accepting_orders=cfg.market_filter.require_accepting_orders,
                tag_filters=cfg.market_filter.tag_filters,
            )
            console.print(
                f"cycle={cycle + 1} markets={report.markets_seen} eligible={report.markets_eligible} "
                f"intents={report.intents_seen} "
                f"orders={report.orders_submitted} cash={broker.portfolio.cash_usdc}"
            )
            for receipt in report.receipts:
                console.print(f"  receipt {receipt.order_id}: {receipt.message}")
            for rejection in report.rejections:
                console.print(f"  rejected {rejection}")
            if cycle < cycles - 1:
                time.sleep(interval)
    finally:
        gamma.close()
        books.close()


if __name__ == "__main__":
    app()
