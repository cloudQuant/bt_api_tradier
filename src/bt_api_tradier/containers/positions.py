"""Frozen-safe Tradier Position container (`GET /accounts/{account_id}/positions`).

Official Tradier `Position` fields (`https://docs.tradier.com/`):
- `id`: integer position identifier
- `symbol`: equity ticker (`AAPL`) or OCC option symbol (`AAPL261218C00200000`)
- `quantity`: signed float/decimal (`> 0` for LONG, `< 0` for SHORT)
- `cost_basis`: TOTAL position cost basis in USD (e.g. 10 shares at $189.25 -> `1892.50`;
  2 option contracts at $4.50 with 100 multiplier -> `900.00`; short positions carry negative
  `cost_basis`). Thus `avg_price = abs(cost_basis) / (abs(quantity) * contract_multiplier)`.
- `date_acquired`: ISO-8601 timestamp
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import clean_tradier_str, to_decimal
from bt_api_tradier.symbol_codec import is_occ_option_symbol

__all__ = [
    "TradierPositionData",
    "compute_tradier_unit_avg_price",
    "extract_tradier_position_rows",
]


def extract_tradier_position_rows(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Unwrap `{"positions": {"position": ...}}` or `{"positions": "null"}`."""
    return unwrap_tradier_items(raw, outer_key="positions", inner_key="position")


def compute_tradier_unit_avg_price(
    *,
    cost_basis: Decimal,
    quantity: Decimal,
    symbol: str,
    contract_multiplier: Decimal | None = None,
) -> Decimal:
    """Convert Tradier total USD `cost_basis` into per-share or per-option-premium `avg_price`."""
    abs_qty = abs(quantity)
    if abs_qty <= Decimal("0"):
        return Decimal("0")
    mult = (
        contract_multiplier
        if contract_multiplier is not None and contract_multiplier > Decimal("0")
        else (Decimal("100") if is_occ_option_symbol(symbol) else Decimal("1"))
    )
    denom = abs_qty * mult
    if denom <= Decimal("0"):
        return Decimal("0")
    return abs(cost_basis) / denom


class TradierPositionData(PositionData):
    """Frozen-safe Tradier equity & option position container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_symbol: str | None = None,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_symbol = target_symbol
        self.total_cost_basis: float | None = None
        self.date_acquired: str | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_tradier_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        rows = extract_tradier_position_rows(self.position_data)
        row: Mapping[str, Any] = {}
        if rows:
            want = (self._target_symbol or self.symbol_name or "").strip().upper()
            for cand in rows:
                if str(cand.get("symbol") or "").strip().upper() == want:
                    row = cand
                    break
            if not row and not self._target_symbol:
                row = rows[0]

        sym = (
            clean_tradier_str(row.get("symbol"), upper=True)
            or clean_tradier_str(self.symbol_name, upper=True)
            or ""
        )
        self.position_symbol_name = sym
        self.position_id = clean_tradier_str(row.get("id")) or sym
        qty = to_decimal(row.get("quantity"), "0")
        cost = to_decimal(row.get("cost_basis"), "0")
        self.total_cost_basis = float(cost)
        self.position_volume = float(abs(qty))

        if qty > Decimal("0"):
            self.position_side = "LONG"
        elif qty < Decimal("0"):
            self.position_side = "SHORT"
        else:
            self.position_side = "NET"

        raw_csize = row.get("contract_size")
        csize_dec = to_decimal(raw_csize, "0") if raw_csize is not None else Decimal("0")
        is_opt_sym = is_occ_option_symbol(sym)
        eff_mult = (
            csize_dec
            if (is_opt_sym and csize_dec > Decimal("0"))
            else (Decimal("100") if is_opt_sym else Decimal("1"))
        )
        avg_px = compute_tradier_unit_avg_price(
            cost_basis=cost,
            quantity=qty,
            symbol=sym,
            contract_multiplier=eff_mult,
        )
        self.avg_price = float(avg_px)
        raw_mk = (
            row.get("mark_price")
            if row.get("mark_price") is not None
            else (row.get("last") if row.get("last") is not None else row.get("close"))
        )
        if clean_tradier_str(raw_mk) is not None:
            mk_dec = to_decimal(raw_mk, "0")
            if mk_dec > Decimal("0") and qty != Decimal("0"):
                self.mark_price = float(mk_dec)
                diff = (mk_dec - avg_px) if qty > Decimal("0") else (avg_px - mk_dec)
                self.position_unrealized_pnl = float(diff * abs(qty) * eff_mult)

        self.date_acquired = clean_tradier_str(row.get("date_acquired"))
        self.server_time = parse_epoch_seconds(self.date_acquired)
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["total_cost_basis"] = self.total_cost_basis
        data["date_acquired"] = self.date_acquired
        return data
