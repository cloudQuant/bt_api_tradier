"""Frozen-safe Tradier Symbol Metadata container (`/markets/lookup`, `/search`, `/etb`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import clean_tradier_str
from bt_api_tradier.symbol_codec import is_occ_option_symbol, parse_occ_option_symbol

__all__ = [
    "TradierSymbolData",
]


def _extract_security_row(raw: Any, *, target_symbol: str | None = None) -> Mapping[str, Any]:
    rows: tuple[Mapping[str, Any], ...]
    if isinstance(raw, Mapping) and "securities" in raw:
        rows = unwrap_tradier_items(raw, outer_key="securities", inner_key="security")
    elif isinstance(raw, Mapping) and "options" in raw:
        rows = unwrap_tradier_items(raw, outer_key="options", inner_key="option")
    elif isinstance(raw, Mapping) and "quotes" in raw:
        rows = unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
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
        for r in rows:
            if str(r.get("symbol") or "").strip().upper() == want:
                return r
    return rows[0]


class TradierSymbolData(SymbolData):
    """Frozen-safe Tradier security & option instrument specification container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_symbol: str | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_symbol = target_symbol
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.description: str | None = None
        self.listing_exchange: str | None = None
        self.security_type: str | None = None
        self.strike_price: float | None = None
        self.expiration_date: str | None = None
        self.option_type: str | None = None
        self.has_been_init_data = False

    def init_data(self) -> TradierSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.symbol_data = decode_tradier_json(
                self.symbol_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _extract_security_row(self.symbol_data, target_symbol=self._target_symbol)
        sym = (
            clean_tradier_str(row.get("symbol"), upper=True)
            or clean_tradier_str(self._target_symbol, upper=True)
            or ""
        )
        self.symbol_name = sym
        self.description = clean_tradier_str(row.get("description"))
        self.listing_exchange = clean_tradier_str(row.get("exchange")) or clean_tradier_str(
            row.get("exch")
        )
        sec_type = clean_tradier_str(row.get("type"), lower=True) or ""
        self.security_type = sec_type or None

        is_opt = (
            self.asset_type.upper() == "OPT"
            or sec_type == "option"
            or (bool(sym) and is_occ_option_symbol(sym))
        )
        if is_opt:
            self.asset_type = "OPT"
            parsed = parse_occ_option_symbol(sym) if is_occ_option_symbol(sym) else None
            self.base_asset = (
                clean_tradier_str(row.get("underlying"), upper=True)
                or clean_tradier_str(row.get("root_symbol"), upper=True)
                or (parsed.underlying if parsed else sym)
            )
            self.strike_price = opt_decimal_float(row.get("strike")) or (
                float(parsed.strike) if parsed else None
            )
            self.expiration_date = clean_tradier_str(row.get("expiration_date")) or (
                parsed.expiry if parsed else None
            )
            raw_ot = clean_tradier_str(row.get("option_type"), lower=True) or ""
            if raw_ot in {"call", "put"}:
                self.option_type = raw_ot
            elif parsed is not None:
                self.option_type = "call" if parsed.option_right == "C" else "put"
            csize = opt_decimal_float(row.get("contract_size"))
            self.contract_multiplier = csize if (csize is not None and csize > 0) else 100.0
        else:
            self.asset_type = "STK"
            self.base_asset = sym or None
            self.contract_multiplier = 1.0

        self.quote_asset = "USD"
        self.fee_currency = "USD"
        ref_px = (
            opt_decimal_float(row.get("last"))
            or opt_decimal_float(row.get("bid"))
            or opt_decimal_float(row.get("ask"))
            or opt_decimal_float(row.get("close"))
            or opt_decimal_float(row.get("prevclose"))
        )
        # SEC Rule 612: sub-$1.00 US NMS equities allow $0.0001 sub-penny tick increments
        if not is_opt and ref_px is not None and 0.0 < ref_px < 1.0:
            self.price_unit = 0.0001
        else:
            self.price_unit = 0.01
        self.qty_unit = 1.0
        self.min_qty = 1.0
        self.order_types = ("MARKET", "LIMIT", "STOP_MARKET", "STOP_LIMIT")
        self.time_in_force = ("DAY", "GTC")
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["price_tick"] = self.price_unit
        data["description"] = self.description
        data["listing_exchange"] = self.listing_exchange
        data["security_type"] = self.security_type
        data["strike_price"] = self.strike_price
        data["expiration_date"] = self.expiration_date
        data["option_type"] = self.option_type
        return data
