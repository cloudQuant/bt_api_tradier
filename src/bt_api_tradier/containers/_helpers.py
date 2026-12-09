"""Shared pure helpers for frozen Tradier Brokerage API v1 containers.

Handles official Tradier JSON quirks (`https://docs.tradier.com/`):
1. Empty collections are frequently serialized as the literal string `"null"` (e.g.,
   `{"positions": "null"}`, `{"orders": "null"}`, `{"history": "null"}`, `{"options": "null"}`).
2. Single-item collections are serialized as a bare JSON object (`{"position": {...}}`) whereas
   multi-item collections are serialized as a JSON array (`{"position": [{...}, {...}]}`).
3. Account balances (`GET /accounts/{account_id}/balances`) nest buying-power fields under
   `margin`, `pdt`, or `cash` depending on `account_type`.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_tradier.normalization import parse_tradier_timestamp_utc, to_decimal

__all__ = [
    "decode_tradier_json",
    "extract_tradier_balance_metrics",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "parse_tradier_ratelimit_headers",
    "snapshot_payload",
    "unwrap_tradier_items",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_tradier_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[TRADIER] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[TRADIER] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def unwrap_tradier_items(
    raw: Any,
    *,
    outer_key: str,
    inner_key: str,
) -> tuple[Mapping[str, Any], ...]:
    """Unwrap Tradier's `"null"` / single-dict / list polymorphism into a tuple of dicts."""
    if raw is None or raw == "null":
        return ()
    if isinstance(raw, list | tuple):
        return tuple(item for item in raw if isinstance(item, Mapping))
    if not isinstance(raw, Mapping):
        return ()

    if outer_key in raw:
        outer_val = raw.get(outer_key)
        if outer_val is None or outer_val == "null" or outer_val == "":
            return ()
        if isinstance(outer_val, list | tuple):
            return tuple(item for item in outer_val if isinstance(item, Mapping))
        if isinstance(outer_val, Mapping):
            if inner_key in outer_val:
                inner_val = outer_val.get(inner_key)
                if inner_val is None or inner_val == "null":
                    return ()
                if isinstance(inner_val, list | tuple):
                    return tuple(item for item in inner_val if isinstance(item, Mapping))
                if isinstance(inner_val, Mapping):
                    return (inner_val,)
                return ()
            return (outer_val,)
        return ()

    if inner_key in raw:
        inner_val = raw.get(inner_key)
        if inner_val is None or inner_val == "null":
            return ()
        if isinstance(inner_val, list | tuple):
            return tuple(item for item in inner_val if isinstance(item, Mapping))
        if isinstance(inner_val, Mapping):
            return (inner_val,)
        return ()

    return (raw,)


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text or text.lower() in {"null", "none", "nan"}:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse Tradier epoch ms/sec or ISO-8601 timestamp into Unix epoch seconds."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text in {"0", "null", "None"}:
        return None
    return parse_tradier_timestamp_utc(raw_ts).timestamp()


def parse_tradier_ratelimit_headers(headers: Mapping[str, Any]) -> dict[str, int]:
    """Extract `X-Ratelimit-{Allowed,Used,Available,Expiry}` response headers."""
    lower_map = {str(k).strip().lower(): v for k, v in headers.items()}
    out: dict[str, int] = {}
    for field_key, hdr_name in (
        ("allowed", "x-ratelimit-allowed"),
        ("used", "x-ratelimit-used"),
        ("available", "x-ratelimit-available"),
        ("expiry", "x-ratelimit-expiry"),
    ):
        val = lower_map.get(hdr_name)
        if val is not None and str(val).strip().isdigit():
            out[field_key] = int(str(val).strip())
    return out


def extract_tradier_balance_metrics(raw: Any) -> dict[str, Any]:
    """Extract canonical USD balance/margin metrics from `GET /accounts/{account_id}/balances`."""
    bal: Mapping[str, Any]
    if isinstance(raw, Mapping) and isinstance(raw.get("balances"), Mapping):
        bal = raw["balances"]
    elif isinstance(raw, Mapping):
        bal = raw
    else:
        bal = {}

    acct_num = str(bal.get("account_number") or bal.get("account_id") or "").strip()
    acct_type = str(bal.get("account_type") or "margin").strip().lower()

    total_cash = to_decimal(
        bal.get("total_cash") if bal.get("total_cash") is not None else bal.get("cash"), "0"
    )
    market_value = to_decimal(bal.get("market_value"), "0")
    if bal.get("total_equity") is not None:
        total_equity = to_decimal(bal.get("total_equity"), "0")
    elif bal.get("equity") is not None:
        total_equity = to_decimal(bal.get("equity"), "0")
    else:
        total_equity = total_cash + market_value

    open_pl = to_decimal(
        bal.get("open_pl") if bal.get("open_pl") is not None else bal.get("unrealized_pnl"), "0"
    )
    close_pl = to_decimal(bal.get("close_pl"), "0")
    pending_cash = max(Decimal("0"), to_decimal(bal.get("pending_cash"), "0"))
    uncleared_funds = to_decimal(bal.get("uncleared_funds"), "0")
    option_req = max(Decimal("0"), to_decimal(bal.get("option_requirement"), "0"))

    raw_margin = bal.get("margin")
    margin_sub: Mapping[str, Any] = raw_margin if isinstance(raw_margin, Mapping) else {}
    raw_pdt = bal.get("pdt")
    pdt_sub: Mapping[str, Any] = raw_pdt if isinstance(raw_pdt, Mapping) else {}
    raw_cash = bal.get("cash")
    cash_sub: Mapping[str, Any] = raw_cash if isinstance(raw_cash, Mapping) else {}

    stock_bp: Decimal | None = None
    option_bp: Decimal | None = None
    day_trade_bp: Decimal | None = None
    cash_available: Decimal | None = None
    unsettled_funds = Decimal("0")

    if acct_type == "pdt" and pdt_sub:
        stock_bp = to_decimal(pdt_sub.get("stock_buying_power"), "0")
        option_bp = to_decimal(pdt_sub.get("option_buying_power"), "0")
        day_trade_bp = to_decimal(pdt_sub.get("day_trade_buying_power"), "0")
    elif acct_type == "cash" and cash_sub:
        cash_available = to_decimal(cash_sub.get("cash_available"), "0")
        unsettled_funds = to_decimal(cash_sub.get("unsettled_funds"), "0")
        stock_bp = cash_available
        option_bp = cash_available
    elif margin_sub:
        stock_bp = to_decimal(margin_sub.get("stock_buying_power"), "0")
        option_bp = to_decimal(margin_sub.get("option_buying_power"), "0")

    if stock_bp is None:
        if bal.get("buying_power") is not None:
            stock_bp = to_decimal(bal.get("buying_power"), "0")
        elif cash_available is not None:
            stock_bp = cash_available
        else:
            stock_bp = max(Decimal("0"), total_cash - pending_cash)

    if option_bp is None:
        option_bp = stock_bp

    if cash_available is None:
        cash_available = max(Decimal("0"), total_cash - pending_cash)

    used_margin = pending_cash + option_req
    fed_call = to_decimal(pdt_sub.get("fed_call") if pdt_sub else margin_sub.get("fed_call"), "0")
    maint_call = to_decimal(
        pdt_sub.get("maintenance_call") if pdt_sub else margin_sub.get("maintenance_call"), "0"
    )

    return {
        "account_number": acct_num,
        "account_type": acct_type,
        "total_equity": total_equity,
        "total_cash": total_cash,
        "cash_available": cash_available,
        "stock_buying_power": stock_bp,
        "option_buying_power": option_bp,
        "day_trade_buying_power": day_trade_bp if day_trade_bp is not None else stock_bp,
        "market_value": market_value,
        "open_pl": open_pl,
        "close_pl": close_pl,
        "pending_cash": pending_cash,
        "uncleared_funds": uncleared_funds,
        "unsettled_funds": unsettled_funds,
        "option_requirement": option_req,
        "used_margin": used_margin,
        "fed_call": fed_call,
        "maintenance_call": maint_call,
    }
