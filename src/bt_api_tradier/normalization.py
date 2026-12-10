"""Declarative normalization policies, order parameter mapping, and Decimal helpers for Tradier.

Official Tradier Brokerage API v1 rules (`https://docs.tradier.com/brokerage-api/trading`):
- Order `duration` enum: `day`, `gtc`, `pre`, `post` (`IOC` and `FOK` are NOT supported by Tradier).
- Equity `side` enum (`class=equity`): `buy`, `buy_to_cover`, `sell`, `sell_short`.
- Option `side` (`class=option`): `buy_to_open`, `buy_to_close`, `sell_to_open`, `sell_to_close`.
- Single-leg `type` enum: `market`, `limit`, `stop`, `stop_limit` (`post_only` is NOT supported).
- Multileg / Combo `type` enum: `market`, `debit`, `credit`, `even`.
- Order `tag` (client order identifier): 1-255 characters (`[A-Za-z0-9_-]`), returned on order
  queries when `includeTags=true`.
- Historical bars span two official endpoints:
  - Intraday (`1min`, `5min`, `15min`): `GET /markets/timesales`
  - Daily/Weekly/Monthly (`daily`, `weekly`, `monthly`): `GET /markets/history`
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Literal
from zoneinfo import ZoneInfo

from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import (
    InstrumentSpec,
    OrderRequest,
    OrderSide,
    OrderType,
    PositionEffect,
    TimeInForce,
)
from bt_api_base.contracts.plugins import VenueNormalizationSpec

_NY_TZ = ZoneInfo("America/New_York")
_TAG_RE = re.compile(r"^[A-Za-z0-9_-]{1,255}$")

_EQUITY_SIDES: frozenset[str] = frozenset({"buy", "buy_to_cover", "sell", "sell_short"})
_OPTION_SIDES: frozenset[str] = frozenset(
    {"buy_to_open", "buy_to_close", "sell_to_open", "sell_to_close"}
)
_VALID_DURATIONS: frozenset[str] = frozenset({"day", "gtc", "pre", "post"})

_TIMEFRAME_MAP: dict[str, tuple[Literal["timesales", "history"], str]] = {
    "1m": ("timesales", "1min"),
    "1min": ("timesales", "1min"),
    "minute": ("timesales", "1min"),
    "5m": ("timesales", "5min"),
    "5min": ("timesales", "5min"),
    "15m": ("timesales", "15min"),
    "15min": ("timesales", "15min"),
    "1d": ("history", "daily"),
    "d": ("history", "daily"),
    "day": ("history", "daily"),
    "daily": ("history", "daily"),
    "1w": ("history", "weekly"),
    "w": ("history", "weekly"),
    "week": ("history", "weekly"),
    "weekly": ("history", "weekly"),
    "1mo": ("history", "monthly"),
    "1month": ("history", "monthly"),
    "month": ("history", "monthly"),
    "monthly": ("history", "monthly"),
}

__all__ = [
    "build_tradier_opt_normalization_spec",
    "build_tradier_stk_normalization_spec",
    "clean_tradier_str",
    "derive_tradier_order_tag",
    "infer_tradier_history_trade_side",
    "is_fill_after_cursor",
    "map_tradier_duration",
    "map_tradier_equity_side",
    "map_tradier_option_side",
    "map_tradier_single_order_type",
    "parse_tradier_fills_cursor",
    "parse_tradier_timestamp_utc",
    "resolve_order_quantity_int",
    "resolve_tradier_bar_endpoint",
    "to_decimal",
    "validate_tradier_opt_quantity_unit",
    "validate_tradier_stk_quantity_unit",
]


def clean_tradier_str(
    value: Any,
    *,
    upper: bool = False,
    lower: bool = False,
) -> str | None:
    """Return stripped text or `None` for `None`, `bool`, blank, or `'null'`/`'none'`."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text or text.lower() in {"null", "none"}:
        return None
    if upper:
        return text.upper()
    if lower:
        return text.lower()
    return text


def build_tradier_stk_normalization_spec() -> VenueNormalizationSpec:
    """Normalization metadata for `TRADIER___STK` (US Equities & ETFs)."""
    return VenueNormalizationSpec(
        venue="TRADIER",
        market_type="STK",
        default_quantity_unit="shares",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def build_tradier_opt_normalization_spec() -> VenueNormalizationSpec:
    """Normalization metadata for `TRADIER___OPT` (US Listed Options)."""
    return VenueNormalizationSpec(
        venue="TRADIER",
        market_type="OPT",
        default_quantity_unit="contracts",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def to_decimal(value: Any, default: str | None = "0") -> Decimal:
    """Parse any int/str/Decimal value into `Decimal` without binary float contamination."""
    if value is None or isinstance(value, bool):
        if default is None:
            raise ContractError("[TRADIER] Required Decimal field is None")
        return Decimal(default)
    if isinstance(value, Decimal):
        if not value.is_finite():
            if default is None:
                raise ContractError("[TRADIER] Non-finite Decimal value")
            return Decimal(default)
        return value
    text = str(value).strip()
    if not text or text.lower() in {"null", "none", "nan", "inf", "-inf"}:
        if default is None:
            raise ContractError(f"[TRADIER] Invalid Decimal text: {value!r}")
        return Decimal(default)
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[TRADIER] Unparseable Decimal value {value!r}") from exc
        return Decimal(default)
    if not dec.is_finite():
        if default is None:
            raise ContractError(f"[TRADIER] Non-finite Decimal value {value!r}")
        return Decimal(default)
    return dec


def validate_tradier_stk_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` on `TRADIER___STK`."""
    if request.quantity_unit not in {"shares", "base", "lots"}:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Unsupported quantity_unit={request.quantity_unit!r} on US equities; "
            "expected 'shares' (or 'base' / 'lots')."
        )


def validate_tradier_opt_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` on `TRADIER___OPT`."""
    if request.quantity_unit not in {"contracts", "lots", "shares", "base"}:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Unsupported quantity_unit={request.quantity_unit!r} on US options; "
            "expected 'contracts' (or 'lots' / 'shares' divisible by contract_multiplier=100)."
        )


def resolve_order_quantity_int(
    request: OrderRequest,
    spec: InstrumentSpec | None,
    *,
    market_type: str,
) -> int:
    """Convert `OrderRequest.quantity` into whole integer shares (`STK`) or contracts (`OPT`)."""
    if isinstance(request.quantity, bool):
        raise TypeError("Tradier order quantities forbid bool; pass Decimal")
    mt = market_type.strip().upper()
    qty = request.quantity
    if qty <= Decimal("0"):
        raise ContractError("[TRADIER] Order quantity must be > 0")

    if mt == "OPT":
        validate_tradier_opt_quantity_unit("TRADIER___OPT", request)
        mult = (
            spec.contract_multiplier
            if spec is not None and spec.contract_multiplier > Decimal("0")
            else Decimal("100")
        )
        if request.quantity_unit in {"shares", "base"}:
            if (qty % mult) != Decimal("0"):
                raise ContractError(
                    f"[TRADIER___OPT] Option share quantity {qty} must be a whole multiple of "
                    f"contract_multiplier {mult}"
                )
            contracts = qty / mult
        else:
            contracts = qty
        if contracts != contracts.to_integral_value() or contracts < Decimal("1"):
            raise ContractError(
                f"[TRADIER___OPT] Option contracts must be a positive integer, got {contracts}"
            )
        return int(contracts)

    validate_tradier_stk_quantity_unit("TRADIER___STK", request)
    lot = spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
    shares = (qty * Decimal("100")) if request.quantity_unit == "lots" else qty
    if (
        (shares % lot) != Decimal("0")
        or shares != shares.to_integral_value()
        or shares < Decimal("1")
    ):
        raise ContractError(
            "[TRADIER___STK] Equity order quantity must be a positive whole share count, "
            f"got {shares}"
        )
    return int(shares)


def derive_tradier_order_tag(
    client_order_id: str | None,
    *,
    explicit_tag: str | None = None,
) -> str | None:
    """Validate and return Tradier order `tag` (`^[A-Za-z0-9_-]{1,255}$`)."""
    candidate = explicit_tag if explicit_tag is not None else client_order_id
    if candidate is None:
        return None
    cleaned = str(candidate).strip()
    if not cleaned:
        return None
    if not _TAG_RE.fullmatch(cleaned):
        raise ContractError(
            f"[TRADIER] Order tag / client_order_id {cleaned!r} violates official Tradier tag "
            "format (1-255 ASCII letters, digits, '-', or '_')"
        )
    return cleaned


def map_tradier_equity_side(request: OrderRequest) -> str:
    """Map `OrderRequest` to Tradier `class=equity` side (`buy`..`buy_to_cover`)."""
    explicit = str(request.venue_extensions.get("tradier_side") or "").strip().lower()
    if explicit:
        if explicit not in _EQUITY_SIDES:
            raise ContractError(
                f"[TRADIER___STK] Invalid tradier_side={explicit!r}; "
                f"expected one of {sorted(_EQUITY_SIDES)}"
            )
        return explicit

    short_flag = bool(request.venue_extensions.get("short", False))
    is_close = request.reduce_only or request.position_effect in {
        PositionEffect.CLOSE,
        PositionEffect.CLOSE_TODAY,
        PositionEffect.CLOSE_YESTERDAY,
    }
    if request.side == OrderSide.BUY:
        if is_close or short_flag:
            return "buy_to_cover"
        return "buy"
    if request.position_effect == PositionEffect.OPEN and short_flag:
        return "sell_short"
    if short_flag:
        return "sell_short"
    return "sell"


def map_tradier_option_side(request: OrderRequest) -> str:
    """Map `OrderRequest` to Tradier `class=option` side (`buy_to_open`..`sell_to_close`)."""
    explicit = (
        str(
            request.venue_extensions.get("option_side")
            or request.venue_extensions.get("tradier_side")
            or ""
        )
        .strip()
        .lower()
    )
    if explicit:
        if explicit not in _OPTION_SIDES:
            raise ContractError(
                f"[TRADIER___OPT] Invalid option_side={explicit!r}; "
                f"expected one of {sorted(_OPTION_SIDES)}"
            )
        return explicit

    is_close = request.reduce_only or request.position_effect in {
        PositionEffect.CLOSE,
        PositionEffect.CLOSE_TODAY,
        PositionEffect.CLOSE_YESTERDAY,
    }
    if request.side == OrderSide.BUY:
        return "buy_to_close" if is_close else "buy_to_open"
    return "sell_to_close" if is_close else "sell_to_open"


def map_tradier_duration(request: OrderRequest) -> str:
    """Map `TimeInForce` / `venue_extensions['duration']` to Tradier `day | gtc | pre | post`."""
    explicit = str(request.venue_extensions.get("duration") or "").strip().lower()
    if explicit:
        if explicit not in _VALID_DURATIONS:
            raise ContractError(
                f"[TRADIER] Invalid duration={explicit!r}; "
                f"expected one of {sorted(_VALID_DURATIONS)}"
            )
        return explicit

    session = str(request.venue_extensions.get("extended_session") or "").strip().lower()
    if session in {"pre", "post"}:
        return session

    if request.time_in_force == TimeInForce.DAY:
        return "day"
    if request.time_in_force == TimeInForce.GTC:
        return "gtc"
    raise CapabilityNotSupportedError(
        f"[TRADIER] Official Tradier order duration supports 'day', 'gtc', 'pre', and 'post' only "
        f"(got time_in_force={request.time_in_force.value!r})"
    )


def map_tradier_single_order_type(request: OrderRequest) -> str:
    """Map `OrderType` to official single-leg Tradier `market | limit | stop | stop_limit`."""
    if request.post_only or request.order_type == OrderType.POST_ONLY:
        raise CapabilityNotSupportedError(
            "[TRADIER] Official Tradier Brokerage API does not support post_only orders"
        )
    if request.order_type == OrderType.MARKET:
        return "market"
    if request.order_type == OrderType.LIMIT:
        return "limit"
    if request.order_type == OrderType.STOP_MARKET:
        return "stop"
    if request.order_type == OrderType.STOP_LIMIT:
        return "stop_limit"
    raise CapabilityNotSupportedError(f"[TRADIER] Unsupported order_type={request.order_type!r}")


def resolve_tradier_bar_endpoint(
    timeframe: str,
) -> tuple[Literal["timesales", "history"], str]:
    """Resolve `timeframe` into `('timesales'|'history', native_interval)`."""
    raw = str(timeframe or "").strip()
    if raw == "1M":
        return "history", "monthly"
    key = raw.lower()
    if key not in _TIMEFRAME_MAP:
        raise CapabilityNotSupportedError(
            f"[TRADIER] Unsupported bar timeframe {timeframe!r}; Tradier supports "
            "'1m'/'5m'/'15m' (/markets/timesales) and '1d'/'1w'/'1M' (/markets/history)."
        )
    return _TIMEFRAME_MAP[key]


def infer_tradier_history_trade_side(
    *,
    raw_qty: Decimal,
    amount: Decimal,
    trade_type: str = "",
    description: str = "",
    has_sub: bool = True,
) -> OrderSide | None:
    """Infer execution side (`BUY` vs `SELL`) from Tradier `/history` event fields.

    Checks explicit side tokens (`sell`/`sold` vs `buy`/`bought`) and signed `quantity` BEFORE
    `amount` cashflow sign so low-premium closing sales whose commission exceeds gross proceeds
    (e.g. `quantity=-1, price=0.01, commission=1.30, amount=-0.30`) are NEVER inverted to `BUY`.
    """
    tt = trade_type.strip().lower()
    desc = description.strip().lower()
    combined = f"{tt} {desc}"
    has_sell_kw = any(tok in combined for tok in ("sell", "sold", "short"))
    has_buy_kw = any(tok in combined for tok in ("buy", "bought", "cover"))

    if has_sell_kw and not has_buy_kw:
        return OrderSide.SELL
    if has_buy_kw and not has_sell_kw:
        return OrderSide.BUY
    if raw_qty < Decimal("0"):
        return OrderSide.SELL
    if raw_qty > Decimal("0"):
        if amount > Decimal("0") and has_sub:
            return OrderSide.SELL
        return OrderSide.BUY
    if amount > Decimal("0") and has_sub:
        return OrderSide.SELL
    if amount < Decimal("0"):
        return OrderSide.BUY
    return None


def _epoch_decimal_to_utc(dec: Decimal) -> datetime:
    if not dec.is_finite() or dec <= Decimal("0"):
        return datetime.now(UTC)
    if dec >= Decimal("1e17"):
        sec_dec = dec / Decimal("1e9")
    elif dec >= Decimal("1e14"):
        sec_dec = dec / Decimal("1e6")
    elif dec >= Decimal("1e11"):
        sec_dec = dec / Decimal("1e3")
    else:
        sec_dec = dec
    try:
        return datetime.fromtimestamp(float(sec_dec), tz=UTC)
    except (OverflowError, ValueError, OSError):
        return datetime.now(UTC)


def parse_tradier_timestamp_utc(raw_ts: Any) -> datetime:
    """Parse Tradier epoch ns/us/ms/sec, ISO-8601, or `YYYY-MM-DD`/`date` into UTC `datetime`."""
    if isinstance(raw_ts, datetime):
        return raw_ts.astimezone(UTC) if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=UTC)
    if isinstance(raw_ts, date):
        return datetime(raw_ts.year, raw_ts.month, raw_ts.day, 0, 0, tzinfo=UTC)
    if raw_ts is None or isinstance(raw_ts, bool):
        return datetime.now(UTC)

    if isinstance(raw_ts, int | float | Decimal):
        try:
            dec = raw_ts if isinstance(raw_ts, Decimal) else Decimal(str(raw_ts))
        except InvalidOperation:
            return datetime.now(UTC)
        return _epoch_decimal_to_utc(dec)

    text = str(raw_ts).strip()
    if not text or text.lower() == "null":
        return datetime.now(UTC)

    if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", text):
        try:
            return _epoch_decimal_to_utc(Decimal(text))
        except InvalidOperation:
            return datetime.now(UTC)

    # YYYY-MM-DD date string from /markets/history
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        parts = [int(p) for p in text.split("-")]
        try:
            return datetime(parts[0], parts[1], parts[2], 0, 0, tzinfo=UTC)
        except ValueError:
            return datetime.now(UTC)

    # ISO-8601 (Tradier uses e.g. `2026-10-02T13:45:06.213Z` or `2026-10-02T09:30:00` NY local)
    iso_norm = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(iso_norm)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=_NY_TZ).astimezone(UTC)
        return parsed.astimezone(UTC)
    except ValueError:
        return datetime.now(UTC)


def parse_tradier_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse monotonic `"{epoch_ms}:{fill_id}"` pagination cursor."""
    if cursor is None or not str(cursor).strip():
        return -1, ""
    raw = str(cursor).strip()
    if ":" not in raw:
        raise ContractError(f"[TRADIER] Invalid fills cursor {cursor!r}; expected '<ms>:<fill_id>'")
    ms_part, fid_part = raw.split(":", 1)
    if not ms_part.isdigit() or not fid_part:
        raise ContractError(f"[TRADIER] Invalid fills cursor {cursor!r}; expected '<ms>:<fill_id>'")
    return int(ms_part), fid_part


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if cursor_ms < 0:
        return True
    return (exec_ms, fill_id) > (cursor_ms, cursor_fid)
