"""Projection of Tradier equity, ETF, and option chain metadata into `InstrumentSpec`."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_tradier.normalization import to_decimal
from bt_api_tradier.symbol_codec import (
    TradierSymbolCodec,
    format_occ_option_symbol,
    is_occ_option_symbol,
    parse_occ_option_symbol,
)

__all__ = [
    "project_tradier_instrument_rules",
    "project_tradier_opt_instrument_rules",
    "project_tradier_stk_instrument_rules",
]


def _extract_rows(raw: Any) -> list[Mapping[str, Any]]:
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, Mapping)]
    if not isinstance(raw, Mapping):
        return []
    # `/markets/options/chains` -> `{"options": {"option": [...] | {...}}}`
    if "options" in raw:
        opts = raw.get("options")
        if isinstance(opts, Mapping):
            opt = opts.get("option")
            if isinstance(opt, list):
                return [r for r in opt if isinstance(r, Mapping)]
            if isinstance(opt, Mapping):
                return [opt]
        return []
    # `/markets/quotes` -> `{"quotes": {"quote": [...] | {...}}}`
    if "quotes" in raw:
        quotes = raw.get("quotes")
        if isinstance(quotes, Mapping):
            q = quotes.get("quote")
            if isinstance(q, list):
                return [r for r in q if isinstance(r, Mapping)]
            if isinstance(q, Mapping):
                return [q]
        return []
    # `/markets/lookup`, `/markets/search`, `/markets/etb` -> `{"securities": {"security": ...}}`
    if "securities" in raw:
        sec_wrap = raw.get("securities")
        if isinstance(sec_wrap, Mapping):
            sec = sec_wrap.get("security")
            if isinstance(sec, list):
                return [r for r in sec if isinstance(r, Mapping)]
            if isinstance(sec, Mapping):
                return [sec]
        return []
    return [raw]


def project_tradier_stk_instrument_rules(raw: Any) -> tuple[InstrumentSpec, ...]:
    """Project Tradier `/markets/lookup`, `/markets/search`, or `/markets/quotes` rows for `STK`."""
    codec = TradierSymbolCodec("STK")
    rows = _extract_rows(raw)
    out: list[InstrumentSpec] = []
    for row in rows:
        sec_type = str(row.get("type") or "stock").strip().lower()
        if sec_type == "option":
            continue
        sym_raw = str(row.get("symbol") or "").strip().upper()
        if not sym_raw or is_occ_option_symbol(sym_raw):
            continue
        try:
            canon = codec.to_canonical_symbol(sym_raw)
        except ContractError:
            continue
        exch_code = str(row.get("exchange") or row.get("exch") or "US").strip().upper() or "US"
        # SEC Reg NMS & Tradier 4-decimal precision for sub-$1.00 stocks
        ref_px = to_decimal(row.get("last") or row.get("bid") or row.get("close"), "0")
        tick = (
            Decimal("0.0001")
            if (Decimal("0") < ref_px < Decimal("1"))
            else to_decimal(row.get("tick_size"), "0.01")
        )
        if tick <= Decimal("0"):
            tick = Decimal("0.01")
        inst_id = InstrumentId(
            venue="TRADIER",
            market_type="STK",
            canonical_symbol=canon,
            native_symbol=canon,
            base_ccy=canon,
            quote_ccy="USD",
            settle_ccy="USD",
            exchange_code=exch_code,
        )
        out.append(
            InstrumentSpec(
                instrument_id=inst_id,
                native_quantity_unit="shares",
                tick_size=tick,
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
        )
    return tuple(out)


def project_tradier_opt_instrument_rules(raw: Any) -> tuple[InstrumentSpec, ...]:
    """Project Tradier `/markets/options/chains` or option quotes into `OPT` `InstrumentSpec`s."""
    rows = _extract_rows(raw)
    out: list[InstrumentSpec] = []
    for row in rows:
        sym_raw = str(row.get("symbol") or "").strip().upper()
        underlying = str(row.get("underlying") or row.get("root_symbol") or "").strip().upper()
        exp_date = str(row.get("expiration_date") or "").strip()
        opt_type = str(row.get("option_type") or "").strip().lower()
        strike_val = row.get("strike")

        occ_sym: str | None = None
        if sym_raw and is_occ_option_symbol(sym_raw):
            occ_sym = parse_occ_option_symbol(sym_raw).occ_symbol
        elif (
            underlying
            and exp_date
            and opt_type in {"call", "put", "c", "p"}
            and strike_val is not None
        ):
            right = "C" if opt_type.startswith("c") else "P"
            try:
                occ_sym = format_occ_option_symbol(
                    underlying, exp_date, right, to_decimal(strike_val, "0")
                )
            except ContractError:
                occ_sym = None
        if occ_sym is None:
            continue

        parsed = parse_occ_option_symbol(occ_sym)
        csize = to_decimal(row.get("contract_size"), "100")
        if csize <= Decimal("0"):
            csize = Decimal("100")
        exch_code = str(row.get("exch") or row.get("exchange") or "OPRA").strip().upper() or "OPRA"
        tick = to_decimal(row.get("tick_size"), "0.01")
        if tick <= Decimal("0"):
            tick = Decimal("0.01")

        inst_id = InstrumentId(
            venue="TRADIER",
            market_type="OPT",
            canonical_symbol=parsed.occ_symbol,
            native_symbol=parsed.occ_symbol,
            base_ccy=underlying or parsed.underlying,
            quote_ccy="USD",
            settle_ccy="USD",
            exchange_code=exch_code,
            expiry=parsed.expiry,
            option_right=parsed.option_right,
            strike=parsed.strike,
        )
        out.append(
            InstrumentSpec(
                instrument_id=inst_id,
                native_quantity_unit="contracts",
                tick_size=tick,
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=csize,
            )
        )
    return tuple(out)


def project_tradier_instrument_rules(
    raw: Sequence[Mapping[str, Any]] | Mapping[str, Any],
    *,
    market_type: str = "STK",
) -> tuple[InstrumentSpec, ...]:
    """Dispatch `InstrumentSpec` projection by `market_type` (`STK` vs `OPT`)."""
    if str(market_type or "STK").strip().upper() == "OPT":
        return project_tradier_opt_instrument_rules(raw)
    return project_tradier_stk_instrument_rules(raw)
