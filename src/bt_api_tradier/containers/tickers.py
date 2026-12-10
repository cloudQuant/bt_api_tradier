"""Frozen-safe Tradier Level-1 NBBO Ticker container (REST `/markets/quotes` & Market WS).

Supports:
1. REST `GET /markets/quotes` & `POST /markets/quotes` (`quotes.quote` single object or list).
2. REST `GET /markets/options/chains` option quote row (`options.option`).
3. Market WebSocket (`wss://ws.tradier.com/v1/markets/events`) & HTTP stream events:
   - `type="quote"`: `symbol`, `bid`, `bidsz`, `bidexch`, `biddate`, `ask`, `asksz`, `askexch`
   - `type="trade"` / `"tradex"`: `symbol`, `exch`, `price`, `size`, `cvol`, `date`, `last`
   - `type="summary"`: `symbol`, `open`, `high`, `low`, `prevClose`

Unit fidelity:
- For US equities/ETFs (`STK`, `type != "option"`), Tradier NBBO `bidsize`/`bidsz` and
  `asksize`/`asksz` are reported in round lots (`lot_size`, standard 100 shares/lot). We expose
  both share-denominated `bid_volume`/`ask_volume` (`lots * lot_size`) and `bid_lots`/`ask_lots`.
- For listed options (`OPT`, `type == "option"` or OCC symbol), `bidsize`/`asksize` are reported
  directly in option contracts (`1` = `1` contract).
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import clean_tradier_str, to_decimal
from bt_api_tradier.symbol_codec import is_occ_option_symbol

__all__ = [
    "TradierTickerData",
    "extract_tradier_quote_row",
]


def extract_tradier_quote_row(
    raw: Any,
    *,
    target_symbol: str | None = None,
) -> Mapping[str, Any]:
    """Extract a single quote/stream dict matching `target_symbol` (or first item)."""
    rows: tuple[Mapping[str, Any], ...]
    if isinstance(raw, Mapping) and "quotes" in raw:
        rows = unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
    elif isinstance(raw, Mapping) and "options" in raw:
        rows = unwrap_tradier_items(raw, outer_key="options", inner_key="option")
    elif isinstance(raw, list | tuple):
        rows = tuple(r for r in raw if isinstance(r, Mapping))
    elif isinstance(raw, Mapping):
        rows = (raw,)
    else:
        rows = ()

    if not rows:
        return {}
    if target_symbol:
        want = target_symbol.strip().upper()
        for row in rows:
            sym = str(row.get("symbol") or "").strip().upper()
            if sym == want or sym.replace("/", ".") == want.replace("/", "."):
                return row
    return rows[0]


def _resolve_size_multiplier(
    row: Mapping[str, Any], *, symbol_name: str, asset_type: str
) -> Decimal:
    sec_type = str(row.get("type") or "").strip().lower()
    sym = str(row.get("symbol") or symbol_name or "").strip().upper()
    # Stream events have `"type": "quote" | "trade" | "summary"`; check OCC symbol or asset_type!
    if asset_type.upper() == "OPT" or sec_type == "option" or is_occ_option_symbol(sym):
        return Decimal("1")
    explicit_lot = row.get("lot_size")
    if explicit_lot is not None:
        lot_dec = to_decimal(explicit_lot, "100")
        if lot_dec > Decimal("0"):
            return lot_dec
    return Decimal("100")


class TradierTickerData(TickerData):
    """Frozen-safe Tradier Level-1 NBBO Ticker container for Equities, ETFs, and Options."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "TRADIER"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.bid_lots: float | None = None
        self.ask_lots: float | None = None
        self.bid_exchange: str | None = None
        self.ask_exchange: str | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.all_data: dict[str, Any] | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_tradier_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_tradier_quote_row(self.ticker_data, target_symbol=self.symbol_name)
        sym = (
            clean_tradier_str(row.get("symbol"), upper=True)
            or clean_tradier_str(self.symbol_name, upper=True)
            or ""
        )
        self.ticker_symbol_name = sym or self.symbol_name

        mult = _resolve_size_multiplier(row, symbol_name=sym, asset_type=self.asset_type)
        raw_bid_sz = row.get("bidsize") if row.get("bidsize") is not None else row.get("bidsz")
        raw_ask_sz = row.get("asksize") if row.get("asksize") is not None else row.get("asksz")

        self.bid_price = opt_decimal_float(row.get("bid"))
        self.ask_price = opt_decimal_float(row.get("ask"))
        self.bid_lots = opt_decimal_float(raw_bid_sz)
        self.ask_lots = opt_decimal_float(raw_ask_sz)
        if raw_bid_sz is not None:
            self.bid_volume = float(to_decimal(raw_bid_sz, "0") * mult)
        if raw_ask_sz is not None:
            self.ask_volume = float(to_decimal(raw_ask_sz, "0") * mult)

        self.bid_exchange = clean_tradier_str(row.get("bidexch"))
        self.ask_exchange = clean_tradier_str(row.get("askexch"))

        raw_last = row.get("last") if row.get("last") is not None else row.get("price")
        self.last_price = opt_decimal_float(raw_last)
        raw_last_vol = (
            row.get("last_volume") if row.get("last_volume") is not None else row.get("size")
        )
        self.last_volume = opt_decimal_float(raw_last_vol)

        self.open_24h = opt_decimal_float(row.get("open"))
        self.high_24h = opt_decimal_float(row.get("high"))
        self.low_24h = opt_decimal_float(row.get("low"))
        self.prev_close = opt_decimal_float(
            row.get("prevclose") if row.get("prevclose") is not None else row.get("prevClose")
        )
        self.vol_24h = opt_decimal_float(
            row.get("volume") if row.get("volume") is not None else row.get("cvol")
        )

        ts_raw = (
            row.get("trade_date")
            or row.get("bid_date")
            or row.get("biddate")
            or row.get("ask_date")
            or row.get("askdate")
            or row.get("date")
        )
        self.server_time = parse_epoch_seconds(ts_raw)

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "bid_lots": self.bid_lots,
            "ask_lots": self.ask_lots,
            "bid_exchange": self.bid_exchange,
            "ask_exchange": self.ask_exchange,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
        }
        self.has_been_init_data = True
        return self

    def extract_decimals_usd(self) -> dict[str, Decimal | None]:
        """Extract exact USD `Decimal` prices and share/contract BBO sizes without float drift."""
        if not self.has_been_init_data:
            self.init_data()
        row = extract_tradier_quote_row(self.ticker_data, target_symbol=self.symbol_name)
        sym = str(row.get("symbol") or self.symbol_name or "").strip().upper()
        mult = _resolve_size_multiplier(row, symbol_name=sym, asset_type=self.asset_type)

        def _pos_px(val: Any) -> Decimal | None:
            if val is None or isinstance(val, bool) or str(val).strip() in {"", "null", "None"}:
                return None
            dec = to_decimal(val, "0")
            return dec if dec > Decimal("0") else None

        raw_last = row.get("last") if row.get("last") is not None else row.get("price")
        last_px = _pos_px(raw_last)
        ask_px = _pos_px(row.get("ask"))

        raw_bid = row.get("bid")
        bid_px: Decimal | None = None
        if (
            raw_bid is not None
            and not isinstance(raw_bid, bool)
            and str(raw_bid).strip() not in {"", "null", "None"}
        ):
            bid_dec = to_decimal(raw_bid, "-1")
            if bid_dec > Decimal("0") or (
                bid_dec == Decimal("0") and (ask_px is not None or last_px is not None)
            ):
                bid_px = bid_dec

        raw_bid_sz = row.get("bidsize") if row.get("bidsize") is not None else row.get("bidsz")
        raw_ask_sz = row.get("asksize") if row.get("asksize") is not None else row.get("asksz")
        bid_sz = (
            to_decimal(raw_bid_sz, "0") * mult
            if raw_bid_sz is not None and to_decimal(raw_bid_sz, "0") > Decimal("0")
            else None
        )
        ask_sz = (
            to_decimal(raw_ask_sz, "0") * mult
            if raw_ask_sz is not None and to_decimal(raw_ask_sz, "0") > Decimal("0")
            else None
        )

        return {
            "last_price": last_px,
            "bid_price": bid_px,
            "ask_price": ask_px,
            "bid_size": bid_sz,
            "ask_size": ask_sz,
            "open": _pos_px(row.get("open")),
            "high": _pos_px(row.get("high")),
            "low": _pos_px(row.get("low")),
            "prev_close": _pos_px(
                row.get("prevclose") if row.get("prevclose") is not None else row.get("prevClose")
            ),
        }

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
