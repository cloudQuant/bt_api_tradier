"""Frozen-safe Tradier Order container (REST `/accounts/{id}/orders` & Account Events WS).

Honors official Tradier Brokerage API v1 order lifecycle semantics:
- `POST /accounts/{account_id}/orders` returns `{"order": {"id": 1234567, "status": "ok"}}` when
  accepted for routing. `"status": "ok"` on placement maps strictly to `OrderStatus.SUBMITTED`
  (NEVER fake `COMPLETED` / `FILLED`).
- `DELETE /accounts/{account_id}/orders/{id}` returns `{"order": {"id": 1234567, "status": "ok"}}`
  and maps to `OrderStatus.CANCELED` when `is_cancel_ack=True`.
- `GET /accounts/{account_id}/orders` (`includeTags=true`) and Account WebSocket events return
  authoritative OMS statuses (`pending`, `open`, `partially_filled`, `filled`, `canceled`,
  `expired`, `rejected`, `error`, `calculated`, `held`, `accepted_for_bidding`), `tag`
  (`client_order_id`), and `leg` arrays for `multileg` / `combo` / `oto` / `oco` / `otoco` orders.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import clean_tradier_str

__all__ = [
    "TradierOrderData",
    "extract_tradier_order_rows",
    "map_tradier_container_order_status",
]

_TRADIER_CONTAINER_STATUS_MAP: dict[str, OrderStatus] = {
    "ok": OrderStatus.SUBMITTED,
    "submitted": OrderStatus.SUBMITTED,
    "pending": OrderStatus.SUBMITTED,
    "calculated": OrderStatus.SUBMITTED,
    "accepted_for_bidding": OrderStatus.SUBMITTED,
    "held": OrderStatus.ACCEPTED,
    "open": OrderStatus.ACCEPTED,
    "partially_filled": OrderStatus.PARTIAL,
    "partial": OrderStatus.PARTIAL,
    "filled": OrderStatus.COMPLETED,
    "canceled": OrderStatus.CANCELED,
    "cancelled": OrderStatus.CANCELED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
    "error": OrderStatus.REJECTED,
}


def map_tradier_container_order_status(
    raw_status: Any,
    *,
    is_cancel_ack: bool = False,
) -> OrderStatus:
    text = str(raw_status or "").strip().lower()
    if is_cancel_ack and text == "ok":
        return OrderStatus.CANCELED
    return _TRADIER_CONTAINER_STATUS_MAP.get(text, OrderStatus.UNKNOWN)


def extract_tradier_order_rows(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Unwrap `{"orders": {"order": ...}}`, `{"orders": "null"}`, or `{"order": {...}}`."""
    if isinstance(raw, Mapping):
        if "orders" in raw:
            return unwrap_tradier_items(raw, outer_key="orders", inner_key="order")
        if "order" in raw:
            return unwrap_tradier_items(raw, outer_key="order", inner_key="order")
    return unwrap_tradier_items(raw, outer_key="orders", inner_key="order")


def _extract_legs(row: Mapping[str, Any]) -> tuple[dict[str, Any], ...]:
    raw_leg = row.get("leg")
    if isinstance(raw_leg, Mapping):
        return (dict(raw_leg),)
    if isinstance(raw_leg, list | tuple):
        return tuple(dict(item) for item in raw_leg if isinstance(item, Mapping))
    return ()


def _normalize_side_display(raw_side: Any) -> str | None:
    text = str(raw_side or "").strip().lower()
    if not text:
        return None
    if text.startswith("buy"):
        return "BUY"
    if text.startswith("sell"):
        return "SELL"
    return text.upper()


class TradierOrderData(OrderData):
    """Frozen-safe Tradier equity, single-leg option, and multi-leg order container."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
        is_cancel_ack: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self._is_cancel_ack = is_cancel_ack
        self.order_class: str | None = None
        self.native_side: str | None = None
        self.option_symbol: str | None = None
        self.underlying_symbol: str | None = None
        self.reason_description: str | None = None
        self.legs: tuple[dict[str, Any], ...] = ()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_tradier_json(
                self.order_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        rows = extract_tradier_order_rows(self.order_data)
        row: Mapping[str, Any] = {}
        if rows:
            if self._target_order_id:
                want = str(self._target_order_id).strip()
                for cand in rows:
                    if str(cand.get("id") or "").strip() == want:
                        row = cand
                        break
            else:
                row = rows[0]

        self.order_id = clean_tradier_str(row.get("id"))
        self.client_order_id = clean_tradier_str(row.get("tag")) or clean_tradier_str(
            row.get("partner_id")
        )
        self.order_class = clean_tradier_str(row.get("class"), lower=True)

        opt_sym = clean_tradier_str(row.get("option_symbol"), upper=True)
        und_sym = clean_tradier_str(row.get("symbol"), upper=True)
        self.option_symbol = opt_sym
        self.underlying_symbol = und_sym
        if str(self.asset_type or "STK").upper() == "OPT" and opt_sym:
            self.order_symbol_name = opt_sym
        else:
            self.order_symbol_name = opt_sym or und_sym or self.symbol_name

        self.native_side = clean_tradier_str(row.get("side"), lower=True)
        self.order_side = _normalize_side_display(self.native_side)
        self.order_type = clean_tradier_str(row.get("type"), upper=True)
        self.origin_order_type = self.order_class.upper() if self.order_class else None
        self.order_time_in_force = clean_tradier_str(row.get("duration"), upper=True)

        self.order_size = opt_decimal_float(row.get("quantity"))
        self.executed_qty = opt_decimal_float(row.get("exec_quantity"))
        if self.executed_qty is None and row.get("status") == "ok" and not self._is_cancel_ack:
            self.executed_qty = 0.0
        self.order_price = opt_decimal_float(row.get("price"))
        self.order_avg_price = opt_decimal_float(row.get("avg_fill_price"))
        self.stop_loss_trigger_price = opt_decimal_float(row.get("stop_price"))
        self.reason_description = clean_tradier_str(row.get("reason_description"))
        self.legs = _extract_legs(row)

        self.order_status = map_tradier_container_order_status(
            row.get("status"),
            is_cancel_ack=self._is_cancel_ack,
        )
        self.server_time = parse_epoch_seconds(
            clean_tradier_str(row.get("transaction_date"))
            or clean_tradier_str(row.get("create_date"))
            or clean_tradier_str(row.get("request_date"))
        )
        self.has_been_init_data = True
        return self

    def get_legs(self) -> list[dict[str, Any]]:
        """Return a defensive copy of multi-leg / combo / conditional order legs."""
        if not self.has_been_init_data:
            self.init_data()
        return [dict(item) for item in self.legs]

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["order_class"] = self.order_class
        data["native_side"] = self.native_side
        data["option_symbol"] = self.option_symbol
        data["underlying_symbol"] = self.underlying_symbol
        data["reason_description"] = self.reason_description
        data["leg_count"] = len(self.legs)
        return data
