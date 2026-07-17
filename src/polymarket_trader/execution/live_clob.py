from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from polymarket_trader.clients.auth import build_authenticated_clob_client
from polymarket_trader.config import AppConfig
from polymarket_trader.models import OrderBook, OrderIntent, OrderReceipt, Portfolio, Side


@dataclass
class LiveClobBroker:
    client: Any
    portfolio: Portfolio

    @classmethod
    def from_config(cls, config: AppConfig, portfolio: Portfolio | None = None) -> "LiveClobBroker":
        if not config.risk.allow_live_trading:
            raise RuntimeError("Live trading blocked: risk.allow_live_trading is false")
        if os.getenv("POLYMARKET_ENABLE_LIVE") != "YES_I_UNDERSTAND":
            raise RuntimeError("Live trading blocked: set POLYMARKET_ENABLE_LIVE=YES_I_UNDERSTAND")

        private_key = os.getenv(config.live.private_key_env)
        funder_address = os.getenv(config.live.funder_address_env)
        signature_type = int(os.getenv(config.live.signature_type_env, "1"))
        if not private_key or not funder_address:
            raise RuntimeError("Missing live trading credentials in environment")

        client = build_authenticated_clob_client(
            host=config.live.host,
            chain_id=config.live.chain_id,
            private_key=private_key,
            signature_type=signature_type,
            funder_address=funder_address,
        )
        return cls(client=client, portfolio=portfolio or Portfolio())

    def place_limit_order(self, intent: OrderIntent, book: OrderBook | None = None) -> OrderReceipt:
        del book
        try:
            from py_clob_client_v2 import OrderArgs, OrderType, Side as ClobSide

            buy_side = ClobSide.BUY
            sell_side = ClobSide.SELL
        except ImportError as exc:
            try:
                from py_clob_client.clob_types import OrderArgs, OrderType
                from py_clob_client.order_builder.constants import BUY, SELL

                buy_side = BUY
                sell_side = SELL
            except ImportError:
                raise RuntimeError("py-clob-client-v2 is required for live trading") from exc

        side = buy_side if intent.side is Side.BUY else sell_side
        order_args = OrderArgs(
            price=float(intent.price),
            size=float(intent.size),
            side=side,
            token_id=intent.token_id,
        )
        signed_order = self.client.create_order(order_args)
        response = self.client.post_order(signed_order, OrderType.GTC)
        raw = response if isinstance(response, dict) else {"response": response}
        order_id = str(raw.get("orderID", raw.get("order_id", intent.client_order_id)))
        accepted = bool(raw.get("success", True))
        return OrderReceipt(
            order_id=order_id,
            accepted=accepted,
            filled_size=Decimal("0"),
            message=str(raw.get("message", "live order submitted")),
            raw=raw,
        )
