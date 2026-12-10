"""Frozen-safe Tradier Trade, Account History Execution, and Closed Gain/Loss container.

Supports:
1. `GET /accounts/{account_id}/history` (`history.event` with `type="trade"` or `"option"`).
2. `GET /accounts/{account_id}/gainloss` (`gainloss.closed_position`).
3. `GET /markets/timesales?interval=tick` (`series.data`) and Market WS `trade` / `timesale` prints.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import (
    clean_tradier_str,
    infer_tradier_history_trade_side,
    to_decimal,
)

__all__ = [
    "TradierTradeData",
    "extract_tradier_history_trade_rows",
]

_NON_EXEC_OPTION_EVENT_TYPES: frozenset[str] = frozenset(
    {"expiration", "expired", "assignment", "exercise"}
)


def _is_non_execution_option_event(ev: Mapping[str, Any]) -> bool:
    if str(ev.get("type") or "").strip().lower() != "option":
        return False
    opt = ev.get("option")
    if not isinstance(opt, Mapping):
        return False
    opt_kind = str(opt.get("option_type") or opt.get("trade_type") or "").strip().lower()
    px = to_decimal(opt.get("price") if opt.get("price") is not None else ev.get("price"), "0")
    return px <= Decimal("0") and (
        opt_kind in _NON_EXEC_OPTION_EVENT_TYPES or opt.get("price") in (None, "", 0, 0.0)
    )


def extract_tradier_history_trade_rows(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Extract trade/execution rows from `/history`, `/gainloss`, `/timesales`, or WS print."""
    if isinstance(raw, Mapping):
        if "history" in raw:
            events = unwrap_tradier_items(raw, outer_key="history", inner_key="event")
            return tuple(
                ev
                for ev in events
                if (
                    str(ev.get("type") or "").strip().lower() in {"trade", "option"}
                    or isinstance(ev.get("trade"), Mapping)
                )
                and not _is_non_execution_option_event(ev)
            )
        if "gainloss" in raw:
            return unwrap_tradier_items(raw, outer_key="gainloss", inner_key="closed_position")
        if "series" in raw:
            return unwrap_tradier_items(raw, outer_key="series", inner_key="data")
        return (raw,)
    if isinstance(raw, list | tuple):
        return tuple(item for item in raw if isinstance(item, Mapping))
    return ()


def _stable_trade_id(row: Mapping[str, Any], sub: Mapping[str, Any]) -> str:
    explicit = (
        clean_tradier_str(row.get("id"))
        or clean_tradier_str(sub.get("id"))
        or clean_tradier_str(row.get("trade_id"))
    )
    if explicit is not None:
        return explicit
    fingerprint = "|".join(
        [
            str(sub.get("symbol") or row.get("symbol") or ""),
            str(row.get("date") or row.get("time") or row.get("close_date") or ""),
            str(sub.get("price") or row.get("price") or row.get("proceeds") or ""),
            str(sub.get("quantity") or row.get("quantity") or row.get("size") or ""),
            str(row.get("amount") or ""),
        ]
    )
    digest = hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:16]
    return f"trd-{digest}"


class TradierTradeData(TradeData):
    """Frozen-safe Tradier execution fill, gain/loss, and time-and-sales trade container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "TRADIER"
        self.local_update_time = time.time()
        self.realized_gain_loss: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> TradierTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_tradier_json(
                self.trade_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        rows = extract_tradier_history_trade_rows(self.trade_data)
        row = rows[0] if rows else {}
        sub_raw = (
            row.get("trade")
            if isinstance(row.get("trade"), Mapping)
            else (row.get("option") if isinstance(row.get("option"), Mapping) else {})
        )
        sub: Mapping[str, Any] = sub_raw if isinstance(sub_raw, Mapping) else {}

        sym = (
            clean_tradier_str(sub.get("option_symbol"), upper=True)
            or clean_tradier_str(sub.get("symbol"), upper=True)
            or clean_tradier_str(row.get("symbol"), upper=True)
            or clean_tradier_str(self.symbol_name, upper=True)
            or ""
        )
        self.trade_symbol_name = sym
        self.trade_id = _stable_trade_id(row, sub) if row else None
        self.order_id = clean_tradier_str(row.get("order_id")) or clean_tradier_str(
            sub.get("order_id")
        )

        qty_val = (
            sub.get("quantity")
            if sub.get("quantity") is not None
            else (row.get("quantity") if row.get("quantity") is not None else row.get("size"))
        )
        if qty_val is None:
            qty_val = row.get("volume")
        qty_dec = to_decimal(qty_val, "0")
        self.trade_volume = float(abs(qty_dec)) if qty_val is not None else None

        amt_dec = to_decimal(row.get("amount"), "0")
        ttype_raw = (
            clean_tradier_str(sub.get("trade_type")) or clean_tradier_str(row.get("type")) or ""
        )
        desc_raw = (
            clean_tradier_str(sub.get("description"))
            or clean_tradier_str(row.get("description"))
            or ""
        )
        inferred = infer_tradier_history_trade_side(
            raw_qty=qty_dec,
            amount=amt_dec,
            trade_type=ttype_raw,
            description=desc_raw,
            has_sub=bool(sub),
        )
        self.trade_side = inferred.value if inferred is not None else None

        self.trade_type = clean_tradier_str(sub.get("trade_type"), upper=True) or clean_tradier_str(
            row.get("type"), upper=True
        )
        px_raw = sub.get("price") if sub.get("price") is not None else row.get("price")
        if px_raw is None and row.get("proceeds") is not None and abs(qty_dec) > 0:
            px_raw = str(abs(to_decimal(row.get("proceeds"), "0")) / abs(qty_dec))
        self.trade_price = opt_decimal_float(px_raw)

        comm_raw = (
            sub.get("commission") if sub.get("commission") is not None else row.get("commission")
        )
        self.trade_fee = float(abs(to_decimal(comm_raw, "0")))
        self.trade_fee_symbol = "USD"
        self.realized_gain_loss = opt_decimal_float(row.get("gain_loss"))

        ts_raw = row.get("timestamp") or row.get("time") or row.get("date") or row.get("close_date")
        self.trade_time = parse_epoch_seconds(ts_raw)
        self.server_time = self.trade_time
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["realized_gain_loss"] = self.realized_gain_loss
        return data
