"""Frozen-safe Tradier Level-1 NBBO OrderBook container.

Official Tradier FAQ (`https://docs.tradier.com/brokerage-api/overview/faq`):
"Do you offer Level 2 data? We offer Level 1 data only."
Accordingly, `TradierOrderBookData` projects the authoritative Top-of-Book Level-1 NBBO (`bid`,
`bidsize`, `ask`, `asksize`) from `/markets/quotes`, `/markets/options/chains`, or Market WS
`quote` events, explicitly marking `book_depth_level = 1` without synthetic multi-level ladders.
"""

from __future__ import annotations

import time
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_tradier.containers._helpers import decode_tradier_json, snapshot_payload
from bt_api_tradier.containers.tickers import TradierTickerData

__all__ = [
    "TradierOrderBookData",
]


class TradierOrderBookData(OrderBookData):
    """Frozen-safe Tradier Top-of-Book (Level-1 NBBO) orderbook container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.book_depth_level: int = 1
        self._decimal_bids: tuple[tuple[Decimal, Decimal], ...] = ()
        self._decimal_asks: tuple[tuple[Decimal, Decimal], ...] = ()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_book_data = decode_tradier_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        ticker = TradierTickerData(
            self.order_book_data,
            str(self.symbol_name or ""),
            str(self.asset_type or "STK"),
            has_been_json_encoded=True,
        )
        ticker.init_data()
        decs = ticker.extract_decimals_usd()
        self.order_book_symbol_name = ticker.get_ticker_symbol_name() or self.symbol_name
        self.server_time = ticker.get_server_time()

        bid_px = decs["bid_price"]
        ask_px = decs["ask_price"]
        bid_sz = decs["bid_size"] if decs["bid_size"] is not None else Decimal("0")
        ask_sz = decs["ask_size"] if decs["ask_size"] is not None else Decimal("0")

        bids: list[tuple[Decimal, Decimal]] = []
        asks: list[tuple[Decimal, Decimal]] = []
        if bid_px is not None and bid_px > Decimal("0") and bid_sz > Decimal("0"):
            bids.append((bid_px, bid_sz))
        if ask_px is not None and ask_px > Decimal("0") and ask_sz > Decimal("0"):
            asks.append((ask_px, ask_sz))

        self._decimal_bids = tuple(bids)
        self._decimal_asks = tuple(asks)
        self.bid_price_list = [float(px) for px, _ in self._decimal_bids]
        self.bid_volume_list = [float(sz) for _, sz in self._decimal_bids]
        self.bid_trade_nums = [1 for _ in self._decimal_bids]
        self.ask_price_list = [float(px) for px, _ in self._decimal_asks]
        self.ask_volume_list = [float(sz) for _, sz in self._decimal_asks]
        self.ask_trade_nums = [1 for _ in self._decimal_asks]
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "order_book_symbol_name": self.order_book_symbol_name,
            "local_update_time": self.local_update_time,
            "server_time": self.server_time,
            "bid_price_list": list(self.bid_price_list),
            "ask_price_list": list(self.ask_price_list),
            "bid_volume_list": list(self.bid_volume_list),
            "ask_volume_list": list(self.ask_volume_list),
            "bid_trade_nums": list(self.bid_trade_nums),
            "ask_trade_nums": list(self.ask_trade_nums),
            "book_depth_level": self.book_depth_level,
        }
        self.has_been_init_data = True
        return self

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` Top-of-Book USD `Decimal` levels."""
        if not self.has_been_init_data:
            self.init_data()
        return self._decimal_bids, self._decimal_asks

    def get_bid_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_price_list) if self.bid_price_list is not None else None

    def get_ask_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_price_list) if self.ask_price_list is not None else None

    def get_bid_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_volume_list) if self.bid_volume_list is not None else None

    def get_ask_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_volume_list) if self.ask_volume_list is not None else None

    def get_bid_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_trade_nums) if self.bid_trade_nums is not None else None

    def get_ask_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_trade_nums) if self.ask_trade_nums is not None else None

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "order_book_symbol_name": self.order_book_symbol_name,
            "local_update_time": self.local_update_time,
            "server_time": self.server_time,
            "bid_price_list": self.get_bid_price_list(),
            "ask_price_list": self.get_ask_price_list(),
            "bid_volume_list": self.get_bid_volume_list(),
            "ask_volume_list": self.get_ask_volume_list(),
            "bid_trade_nums": self.get_bid_trade_nums(),
            "ask_trade_nums": self.get_ask_trade_nums(),
            "book_depth_level": self.book_depth_level,
        }
