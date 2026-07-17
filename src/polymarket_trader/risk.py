from __future__ import annotations

from decimal import Decimal

from polymarket_trader.config import RiskConfig
from polymarket_trader.models import OrderBook, OrderIntent, Portfolio, RiskDecision, Side


class RiskManager:
    def __init__(self, config: RiskConfig) -> None:
        self.config = config

    def check(
        self,
        intent: OrderIntent,
        *,
        book: OrderBook | None,
        portfolio: Portfolio,
        orders_approved_this_cycle: int,
    ) -> RiskDecision:
        if orders_approved_this_cycle >= self.config.max_orders_per_cycle:
            return RiskDecision(False, "max_orders_per_cycle reached")
        if intent.notional > self.config.max_order_usdc:
            return RiskDecision(False, f"order notional {intent.notional} exceeds max_order_usdc")
        if intent.edge < self.config.min_edge:
            return RiskDecision(False, f"edge {intent.edge} below min_edge")
        if book is not None and book.spread is not None and book.spread > self.config.max_spread:
            return RiskDecision(False, f"spread {book.spread} exceeds max_spread")
        if book is not None and intent.size < book.min_order_size:
            return RiskDecision(False, "size below market min_order_size")
        projected = self._projected_position_notional(intent, portfolio)
        if projected > self.config.max_position_usdc:
            return RiskDecision(False, f"projected position {projected} exceeds max_position_usdc")
        if portfolio.realized_pnl_today < -self.config.max_daily_loss_usdc:
            return RiskDecision(False, "daily loss limit reached")
        return RiskDecision(True, "approved")

    def _projected_position_notional(self, intent: OrderIntent, portfolio: Portfolio) -> Decimal:
        current = portfolio.position_size(intent.token_id)
        next_size = current + intent.size if intent.side is Side.BUY else max(Decimal("0"), current - intent.size)
        return next_size * intent.price

