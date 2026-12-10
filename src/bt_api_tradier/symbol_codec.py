"""Lossless US Equity/ETF (`STK`) and OCC Listed Option (`OPT`) `SymbolCodecPort` for Tradier.

Official Tradier symbol conventions (`https://docs.tradier.com/`):
- Equities & ETFs (`TRADIER___STK`): Uppercase US ticker symbols such as `AAPL`, `MSFT`, `SPY`,
  `QQQ`, `BRK.B` / `BRK/B` (Tradier normalizes class shares with `/` or `.`; canonical & native
  use `.` or `/` consistently, with canonical `BRK.B` <-> native `BRK.B`).
  OCC option symbols are strictly rejected on `STK` to prevent routing an option symbol as stock!
- Listed Options (`TRADIER___OPT`): Compact OCC option symbols (`ROOT` 1-6 chars + `YYMMDD` +
  `C|P` + 8-digit `strike * 1000`), e.g. `AAPL261218C00200000` (`AAPL` 2026-12-18 $200.00 Call)
  or `SPY260220P00657500` (`SPY` 2026-02-20 $657.50 Put). Also accepts 21-char space-padded OCC
  (`AAPL  261218C00200000`) and hyphenated `AAPL-20261218-200-C` / `AAPL-2026-12-18-200-C`,
  normalizing losslessly to compact OCC (`AAPL261218C00200000`).
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Literal

from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec
from bt_api_base.contracts.ports import SymbolCodecPort

_COMPACT_OCC_RE = re.compile(r"^([A-Z][A-Z0-9]{0,5})\s*(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
_HYPHEN_OPT_RE = re.compile(
    r"^([A-Z][A-Z0-9.]{0,5})-(\d{4})-?(\d{2})-?(\d{2})-(\d+(?:\.\d+)?)-([CP])$"
)
_EQUITY_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9]{0,6}(?:[./][A-Z0-9]{1,2})?$")

__all__ = [
    "ParsedOccOption",
    "TradierSymbolCodec",
    "build_default_tradier_specs",
    "format_occ_option_symbol",
    "is_occ_option_symbol",
    "parse_occ_option_symbol",
]


@dataclass(frozen=True, slots=True)
class ParsedOccOption:
    """Decoded components of an OCC equity/ETF/index option symbol."""

    underlying: str
    expiry: str  # YYYY-MM-DD
    option_right: Literal["C", "P"]
    strike: Decimal
    occ_symbol: str


def format_occ_option_symbol(
    underlying: str,
    expiry: str,
    option_right: Literal["C", "P"] | str,
    strike: Decimal | str | int,
) -> str:
    """Format `(underlying, YYYY-MM-DD|YYYYMMDD, C|P, strike)` into compact OCC option symbol."""
    root = str(underlying or "").strip().upper().replace(".", "").replace("/", "")
    if not root or not re.fullmatch(r"[A-Z][A-Z0-9]{0,5}", root):
        raise AmbiguousInstrumentError("TRADIER", str(underlying), candidates=0)

    exp_clean = str(expiry or "").strip().replace("-", "")
    if len(exp_clean) != 8 or not exp_clean.isdigit():
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{expiry}", candidates=0)
    try:
        exp_date = date(int(exp_clean[:4]), int(exp_clean[4:6]), int(exp_clean[6:8]))
    except ValueError as exc:
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{expiry}", candidates=0) from exc

    right = str(option_right or "").strip().upper()
    if right not in {"C", "P"}:
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{option_right}", candidates=0)

    if isinstance(strike, float | bool):
        raise TypeError("Option strike forbids binary float or bool; pass Decimal, int, or str")
    try:
        strike_dec = strike if isinstance(strike, Decimal) else Decimal(str(strike).strip())
    except InvalidOperation as exc:
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{strike}", candidates=0) from exc
    if not strike_dec.is_finite() or strike_dec <= Decimal("0"):
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{strike}", candidates=0)
    scaled = (strike_dec * Decimal("1000")).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    if scaled <= 0 or scaled > Decimal("99999999"):
        raise AmbiguousInstrumentError("TRADIER", f"{underlying}:{strike}", candidates=0)

    yymmdd = exp_date.strftime("%y%m%d")
    return f"{root}{yymmdd}{right}{int(scaled):08d}"


def parse_occ_option_symbol(symbol: str) -> ParsedOccOption:
    """Parse compact OCC, 21-char padded OCC, or `ROOT-YYYYMMDD-STRIKE-C|P` option symbol."""
    raw = str(symbol or "").strip().upper()
    if not raw:
        raise AmbiguousInstrumentError("TRADIER", str(symbol), candidates=0)

    m_occ = _COMPACT_OCC_RE.fullmatch(raw)
    if m_occ is not None:
        root, yy, mm, dd, right_str, strike_digits = m_occ.groups()
        year = 2000 + int(yy)
        try:
            exp_date = date(year, int(mm), int(dd))
        except ValueError as exc:
            raise AmbiguousInstrumentError("TRADIER", symbol, candidates=0) from exc
        strike_int = int(strike_digits)
        if strike_int <= 0:
            raise AmbiguousInstrumentError("TRADIER", symbol, candidates=0)
        strike_dec = (Decimal(strike_int) / Decimal("1000")).normalize()
        if strike_dec == strike_dec.to_integral():
            strike_dec = strike_dec.quantize(Decimal("1"))
        right: Literal["C", "P"] = "C" if right_str == "C" else "P"
        compact = f"{root}{yy}{mm}{dd}{right}{strike_digits}"
        return ParsedOccOption(
            underlying=root,
            expiry=exp_date.isoformat(),
            option_right=right,
            strike=strike_dec,
            occ_symbol=compact,
        )

    m_hyph = _HYPHEN_OPT_RE.fullmatch(raw)
    if m_hyph is not None:
        root, yyyy, mm, dd, strike_str, right_str = m_hyph.groups()
        occ = format_occ_option_symbol(root, f"{yyyy}{mm}{dd}", right_str, strike_str)
        return parse_occ_option_symbol(occ)

    raise AmbiguousInstrumentError("TRADIER", symbol, candidates=0)


def is_occ_option_symbol(symbol: str) -> bool:
    """Return True when `symbol` matches compact/padded OCC or hyphenated option syntax."""
    raw = str(symbol or "").strip().upper()
    return bool(_COMPACT_OCC_RE.fullmatch(raw) or _HYPHEN_OPT_RE.fullmatch(raw))


class TradierSymbolCodec(SymbolCodecPort):
    """Two-key `(venue='TRADIER', market_type='STK'|'OPT')` lossless symbol codec."""

    def __init__(self, market_type: str = "STK") -> None:
        self.venue = "TRADIER"
        norm_mt = str(market_type or "").strip().upper()
        if norm_mt not in {"STK", "OPT"}:
            raise ContractError(
                f"[TRADIER] Unsupported TradierSymbolCodec market_type: {market_type!r}"
            )
        self.market_type = norm_mt

    def _normalize_equity(self, symbol: str) -> str:
        raw = str(symbol or "").strip().upper()
        if not raw or is_occ_option_symbol(raw):
            raise AmbiguousInstrumentError(self.venue, str(symbol), candidates=0)
        if not _EQUITY_SYMBOL_RE.fullmatch(raw):
            raise AmbiguousInstrumentError(self.venue, str(symbol), candidates=0)
        return raw.replace("/", ".")

    def to_canonical_symbol(self, native_symbol: str) -> str:
        if self.market_type == "OPT":
            return parse_occ_option_symbol(native_symbol).occ_symbol
        return self._normalize_equity(native_symbol)

    def to_native_symbol(self, canonical_symbol: str) -> str:
        if self.market_type == "OPT":
            return parse_occ_option_symbol(canonical_symbol).occ_symbol
        # Tradier equity endpoints accept `.` (or `/`); canonical `.` is universally accepted
        return self._normalize_equity(canonical_symbol)

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
    ) -> InstrumentId:
        canon = self.to_canonical_symbol(symbol)
        if catalog:
            matches = [
                spec.instrument_id
                for spec in catalog
                if spec.instrument_id.venue == self.venue
                and spec.instrument_id.market_type == self.market_type
                and (
                    spec.instrument_id.canonical_symbol == canon
                    or spec.instrument_id.native_symbol == canon
                )
            ]
            if len(matches) == 1:
                return matches[0]
            if len(matches) > 1:
                raise AmbiguousInstrumentError(self.venue, symbol, candidates=len(matches))

        if self.market_type == "OPT":
            parsed = parse_occ_option_symbol(canon)
            return InstrumentId(
                venue=self.venue,
                market_type="OPT",
                canonical_symbol=parsed.occ_symbol,
                native_symbol=parsed.occ_symbol,
                base_ccy=parsed.underlying,
                quote_ccy="USD",
                settle_ccy="USD",
                exchange_code="OPRA",
                expiry=parsed.expiry,
                option_right=parsed.option_right,
                strike=parsed.strike,
            )

        return InstrumentId(
            venue=self.venue,
            market_type="STK",
            canonical_symbol=canon,
            native_symbol=canon,
            base_ccy=canon,
            quote_ccy="USD",
            settle_ccy="USD",
            exchange_code="US",
        )


def build_default_tradier_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Return baseline `InstrumentSpec` catalog for common US equities/ETFs or OCC options."""
    mt = str(market_type or "STK").strip().upper()
    codec = TradierSymbolCodec(mt)
    specs: dict[str, InstrumentSpec] = {}
    if mt == "STK":
        for sym in ("AAPL", "MSFT", "SPY", "QQQ", "NVDA", "TSLA", "AMZN", "GOOGL", "META"):
            specs[sym] = InstrumentSpec(
                instrument_id=codec.to_instrument_id(sym),
                native_quantity_unit="shares",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
    else:
        for occ in (
            "AAPL261218C00200000",
            "AAPL261218P00180000",
            "SPY261218C00600000",
            "SPY261218P00550000",
        ):
            specs[occ] = InstrumentSpec(
                instrument_id=codec.to_instrument_id(occ),
                native_quantity_unit="contracts",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("100"),
            )
    return specs
