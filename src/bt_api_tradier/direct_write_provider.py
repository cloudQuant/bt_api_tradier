"""Single-attempt `DirectWriteProviderPort` for Tradier (`TRADIER___STK` & `TRADIER___OPT`).

Enforces L0 write-safety and official Tradier Brokerage API v1 invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O.
2. Never auto-fills `POST /accounts/{id}/orders` responses: official Tradier placement ack
   `{"order": {"id": 1234567, "status": "ok"}}` indicates acceptance for routing and is projected
   strictly as `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`).
3. Enforces official Change Order (`PUT /accounts/{id}/orders/{order_id}`) rules
   (`https://docs.tradier.com/brokerage-api/trading/change-order`):
   `type`, `duration`, `price`, and `stop` modify in-place preserving `order_id`, while `quantity`
   is NOT modifiable (`AMEND_QUANTITY_UNSUPPORTED` -> `WriteStatus.DEFINITE_REJECT`).
4. Maps `AmbiguousWriteError`, post-wire timeouts, and HTTP 5xx/408 to
   `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) without automatic retries.
"""

from __future__ import annotations

import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_tradier.containers import extract_tradier_order_rows
from bt_api_tradier.errors import (
    classify_tradier_error,
    extract_tradier_error_from_exception,
    is_tradier_payload_error,
    redact_tradier_sensitive_data,
)
from bt_api_tradier.feeds.option import TradierRequestDataOption
from bt_api_tradier.feeds.request_base import TradierRequestData
from bt_api_tradier.feeds.stock import TradierRequestDataStock
from bt_api_tradier.normalization import (
    clean_tradier_str,
    derive_tradier_order_tag,
    map_tradier_duration,
    map_tradier_equity_side,
    map_tradier_option_side,
    map_tradier_single_order_type,
    parse_tradier_timestamp_utc,
    resolve_order_quantity_int,
    to_decimal,
)
from bt_api_tradier.symbol_codec import TradierSymbolCodec

__all__ = [
    "TRADIER_MAX_CLIENT_ORDER_ID_LEN",
    "TRADIER_MAX_TRACKED_ORDERS",
    "TradierDirectWriteProvider",
    "create_tradier_direct_write_provider",
    "create_tradier_opt_direct_write_provider",
    "create_tradier_stk_direct_write_provider",
    "map_tradier_lifecycle_status",
    "project_tradier_order_snapshot",
]

TRADIER_MAX_CLIENT_ORDER_ID_LEN = 255
TRADIER_MAX_TRACKED_ORDERS = 10_000

_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)


def _terminal_order_rejection_code(status: OrderLifecycleStatus) -> str | None:
    if status == OrderLifecycleStatus.FILLED:
        return "ORDER_ALREADY_FILLED"
    if status == OrderLifecycleStatus.CANCELED:
        return "ORDER_ALREADY_CANCELED"
    if status in {OrderLifecycleStatus.REJECTED, OrderLifecycleStatus.EXPIRED}:
        return "ORDER_NOT_MODIFIABLE"
    return None

_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_equity_order",
        "place_option_order",
        "place_multileg_order",
        "place_combo_order",
        "place_advanced_order",
        "place_oto_order",
        "place_oco_order",
        "place_otoco_order",
        "make_order",
        "modify_order",
        "cancel_order",
        "create_position_group",
        "update_position_group",
        "delete_position_group",
        "create_watchlist",
        "update_watchlist",
        "delete_watchlist",
        "add_watchlist_symbols",
        "remove_watchlist_symbol",
    }
)


def _clean_id(raw: object) -> str | None:
    return clean_tradier_str(raw)


def map_tradier_lifecycle_status(
    raw_status: Any,
    *,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
    is_cancel_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map Tradier OMS status string to `OrderLifecycleStatus`."""
    text = str(raw_status or "").strip().lower()
    if is_cancel_ack and text in {"ok", "canceled", "cancelled"}:
        return OrderLifecycleStatus.CANCELED
    if is_place_ack and text in {"ok", ""}:
        return OrderLifecycleStatus.SUBMITTED
    if text in {"canceled", "cancelled"}:
        return OrderLifecycleStatus.CANCELED
    if text == "filled":
        return OrderLifecycleStatus.FILLED
    if text in {"partially_filled", "partial"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if text in {"rejected", "error"}:
        return OrderLifecycleStatus.REJECTED
    if text == "expired":
        return OrderLifecycleStatus.EXPIRED
    if text in {"ok", "pending", "submitted", "calculated", "accepted_for_bidding"}:
        return OrderLifecycleStatus.SUBMITTED
    if text in {"open", "held"}:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    if text == "unknown":
        return OrderLifecycleStatus.EXECUTION_UNKNOWN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _map_order_type(raw_type: Any, fallback: OrderType | None = None) -> OrderType:
    text = str(raw_type or "").strip().lower()
    if text in {"limit", "debit", "credit", "even"}:
        return OrderType.LIMIT
    if text == "market":
        return OrderType.MARKET
    if text == "stop_limit":
        return OrderType.STOP_LIMIT
    if text == "stop":
        return OrderType.STOP_MARKET
    return fallback if fallback is not None else OrderType.LIMIT


def _infer_position_effect(native_side: str, fallback: PositionEffect) -> PositionEffect:
    s = native_side.strip().lower()
    if s in {"buy_to_open", "sell_to_open", "sell_short"}:
        return PositionEffect.OPEN
    if s in {"buy_to_close", "sell_to_close", "buy_to_cover"}:
        return PositionEffect.CLOSE
    return fallback


def project_tradier_order_snapshot(
    payload: Mapping[str, Any],
    *,
    route: str,
    account_id: str,
    codec: TradierSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit = "shares",
    fallback_price: Decimal | None = None,
    fallback_stop_price: Decimal | None = None,
    fallback_duration: str | None = None,
    fallback_native_order_type: str | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
    is_cancel_ack: bool = False,
) -> OrderSnapshot:
    """Project a Tradier REST or Account-WS order payload into an immutable `OrderSnapshot`."""
    rows = extract_tradier_order_rows(payload)
    row: Mapping[str, Any] = {}
    if rows:
        if fallback_order_id:
            want_oid = str(fallback_order_id).strip()
            row = next(
                (r for r in rows if str(r.get("id") or "").strip() == want_oid),
                rows[0],
            )
        else:
            row = rows[0]
    elif isinstance(payload, Mapping):
        row = payload

    opt_sym_val = clean_tradier_str(row.get("option_symbol"), upper=True)
    und_sym_val = clean_tradier_str(row.get("symbol"), upper=True)
    raw_sym = (
        (opt_sym_val or und_sym_val or "")
        if codec.market_type == "OPT"
        else (und_sym_val or "")
    )
    canon_sym: str | None = None
    if raw_sym:
        try:
            canon_sym = codec.to_canonical_symbol(raw_sym)
        except Exception:
            canon_sym = None
    if canon_sym is None:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)

    oid = _clean_id(row.get("id")) or _clean_id(fallback_order_id) or ""
    tag_val = _clean_id(row.get("tag")) or _clean_id(row.get("partner_id"))
    eff_coid = clean_tradier_str(client_order_id) or tag_val

    native_side = clean_tradier_str(row.get("side"), lower=True) or ""
    if native_side.startswith("sell"):
        side = OrderSide.SELL
    elif native_side.startswith("buy"):
        side = OrderSide.BUY
    else:
        side = fallback_side

    o_type = _map_order_type(row.get("type"), fallback_order_type)
    orig_qty = (
        to_decimal(row.get("quantity"), "0")
        if row.get("quantity") not in (None, "")
        else (fallback_qty if fallback_qty is not None else Decimal("0"))
    )
    filled_qty = (
        to_decimal(row.get("exec_quantity"), "0")
        if row.get("exec_quantity") not in (None, "")
        else (fallback_filled_qty if fallback_filled_qty is not None else Decimal("0"))
    )

    price: Decimal | None = None
    if row.get("price") not in (None, ""):
        px_dec = to_decimal(row.get("price"), "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    if row.get("avg_fill_price") not in (None, ""):
        avg_dec = to_decimal(row.get("avg_fill_price"), "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    status = (
        force_status
        if force_status is not None
        else map_tradier_lifecycle_status(
            row.get("status"),
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
            is_cancel_ack=is_cancel_ack,
        )
    )

    ts_raw = (
        clean_tradier_str(row.get("transaction_date"))
        or clean_tradier_str(row.get("create_date"))
        or clean_tradier_str(row.get("request_date"))
    )
    updated_at = parse_tradier_timestamp_utc(ts_raw) if ts_raw is not None else datetime.now(UTC)

    extensions: dict[str, Any] = {"exchange": "TRADIER"}
    cls_clean = clean_tradier_str(row.get("class"), lower=True)
    if cls_clean:
        extensions["order_class"] = cls_clean
    eff_native_type = (
        clean_tradier_str(row.get("type"), lower=True)
        or clean_tradier_str(fallback_native_order_type, lower=True)
    )
    if eff_native_type:
        extensions["native_order_type"] = eff_native_type
    if native_side:
        extensions["tradier_side"] = native_side
    eff_dur = (
        clean_tradier_str(row.get("duration"), lower=True)
        or clean_tradier_str(fallback_duration, lower=True)
    )
    if eff_dur:
        extensions["duration"] = eff_dur
    if row.get("stop_price") not in (None, ""):
        stop_dec = to_decimal(row.get("stop_price"), "0")
        if stop_dec > Decimal("0"):
            extensions["stop_price"] = str(stop_dec)
    elif fallback_stop_price is not None and fallback_stop_price > Decimal("0"):
        extensions["stop_price"] = str(fallback_stop_price)
    if tag_val:
        extensions["tag"] = tag_val
    reason_clean = clean_tradier_str(row.get("reason_description"))
    if reason_clean:
        extensions["reason_description"] = reason_clean
    if opt_sym_val:
        extensions["option_symbol"] = opt_sym_val
    if und_sym_val:
        extensions["underlying_symbol"] = und_sym_val

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit=fallback_quantity_unit,
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=_infer_position_effect(native_side, position_effect),
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class TradierDirectWriteProvider:
    """Single-attempt Tradier writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: TradierRequestData | None = None,
        *,
        route: str = "TRADIER___STK",
        max_tracked_orders: int = TRADIER_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "TRADIER___STK").strip().upper()
        self._market_type = "OPT" if self.route.endswith("___OPT") else "STK"
        if feed is not None:
            self._feed: TradierRequestData = feed
        elif self._market_type == "OPT":
            self._feed = TradierRequestDataOption(exchange_name=self.route)
        else:
            self._feed = TradierRequestDataStock(exchange_name=self.route)

        self.execution_ids_trading_day_scoped: bool = False
        self._codec = TradierSymbolCodec(self._market_type)
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._generation = 1
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))
        self._order_id_by_coid: OrderedDict[str, str] = OrderedDict()
        self._order_id_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._order_id_by_tag: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._tag_by_order_id: dict[str, tuple[str, str]] = {}
        self._coid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_order_id: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> TradierRequestData:
        return self._feed

    @property
    def market_type(self) -> str:
        return self._market_type

    def current_session_generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_session_generation(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"TRD-{self._market_type}-{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=account_id,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_venue_order_id(
        self,
        identifier: str,
        *,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            if identifier in self._last_order_by_id:
                return identifier
            if account_id is not None:
                found = self._order_id_by_acct_coid.get((account_id, identifier))
                if found is not None:
                    return found
                with_tag = self._order_id_by_tag.get((account_id, identifier))
                if with_tag is not None:
                    return with_tag
            return self._order_id_by_coid.get(identifier)

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        tag: str | None = None,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            coid = self._coid_by_order_id.get(str(venue_order_id))
            if coid is not None:
                return coid
            if tag and account_id:
                oid_by_tag = self._order_id_by_tag.get((account_id, tag))
                if oid_by_tag is not None:
                    return self._coid_by_order_id.get(oid_by_tag)
            return tag

    def lookup_strategy_id(self, venue_order_id: str) -> str | None:
        with self._lock:
            return self._strategy_by_order_id.get(str(venue_order_id))

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        oid_clean = _clean_id(order_id)
        with self._lock:
            found: OrderSnapshot | None = None
            if oid_clean is not None:
                found = self._last_order_by_id.get(oid_clean)
            elif client_order_id:
                oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
                if oid is not None:
                    found = self._last_order_by_id.get(oid)
            if found is not None and account_id is not None and found.account_id != account_id:
                return None
            return found

    def _record_tracked_order(
        self,
        *,
        oid_str: str,
        coid_str: str,
        tag_str: str | None,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        acct_key = (snap.account_id, coid_str)
        clean_tag = clean_tradier_str(tag_str) or clean_tradier_str(
            snap.venue_extensions.get("tag")
        )
        with self._lock:
            self._order_id_by_coid[coid_str] = oid_str
            self._order_id_by_coid.move_to_end(coid_str)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            if clean_tag:
                tag_key = (snap.account_id, clean_tag)
                prev_tag_key = self._tag_by_order_id.get(oid_str)
                if (
                    prev_tag_key is not None
                    and prev_tag_key != tag_key
                    and self._order_id_by_tag.get(prev_tag_key) == oid_str
                ):
                    self._order_id_by_tag.pop(prev_tag_key, None)
                self._order_id_by_tag[tag_key] = oid_str
                self._order_id_by_tag.move_to_end(tag_key)
                self._tag_by_order_id[oid_str] = tag_key
            self._coid_by_order_id[oid_str] = coid_str
            self._coid_by_order_id.move_to_end(oid_str)
            self._last_order_by_id[oid_str] = snap
            self._last_order_by_id.move_to_end(oid_str)
            if strategy_id is not None:
                self._strategy_by_order_id[oid_str] = strategy_id
                self._strategy_by_order_id.move_to_end(oid_str)

            while len(self._coid_by_order_id) > self._max_tracked_orders:
                evict_oid = next(
                    (
                        cand
                        for cand in self._coid_by_order_id
                        if (s := self._last_order_by_id.get(cand)) is None
                        or s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_oid is not None:
                    evicted_oid = evict_oid
                    evicted_coid = self._coid_by_order_id.pop(evicted_oid)
                else:
                    evicted_oid, evicted_coid = self._coid_by_order_id.popitem(last=False)
                evicted_snap = self._last_order_by_id.pop(evicted_oid, None)
                self._strategy_by_order_id.pop(evicted_oid, None)
                evicted_tag_key = self._tag_by_order_id.pop(evicted_oid, None)
                if (
                    evicted_tag_key is not None
                    and self._order_id_by_tag.get(evicted_tag_key) == evicted_oid
                ):
                    self._order_id_by_tag.pop(evicted_tag_key, None)
                if self._order_id_by_coid.get(evicted_coid) == evicted_oid:
                    self._order_id_by_coid.pop(evicted_coid, None)
                if evicted_snap is not None:
                    ev_acct = (evicted_snap.account_id, evicted_coid)
                    if self._order_id_by_acct_coid.get(ev_acct) == evicted_oid:
                        self._order_id_by_acct_coid.pop(ev_acct, None)
                    ev_snap_tag = clean_tradier_str(evicted_snap.venue_extensions.get("tag"))
                    if ev_snap_tag:
                        ev_snap_tkey = (evicted_snap.account_id, ev_snap_tag)
                        if self._order_id_by_tag.get(ev_snap_tkey) == evicted_oid:
                            self._order_id_by_tag.pop(ev_snap_tkey, None)

    def _redact(self, msg: object) -> str:
        return redact_tradier_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "RATE_LIMIT_EXCEEDED", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_tradier_error_from_exception(
                exc, binding=self._feed.credential_binding
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            sc = getattr(exc, "status_code", None)
            if sc is not None and (int(sc) >= 500 or int(sc) == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> tuple[Mapping[str, Any] | None, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-mapping JSON payload returned by Tradier write endpoint",
            )
        if is_tradier_payload_error(payload):
            classified = classify_tradier_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed Tradier write response",
            )
        return payload, None

    def _resolve_wire_account_id(self, candidate: str | None = None) -> str:
        feed_acct = self._feed.account_id
        if feed_acct:
            return feed_acct
        cand = str(candidate or "").strip()
        if cand and not cand.endswith("-default"):
            return cand
        raise WriteAdmissionDeniedError(
            f"[{self.route}] Missing Tradier brokerage account_id for write endpoint"
        )

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Tradier feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing Tradier Bearer access_token for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                f"[{self.route}] Official Tradier Brokerage API provides no bulk cancel_all "
                "endpoint; cancel open orders individually via cancel_order"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported Tradier raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Tradier write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if len(native_id.client_order_id) > TRADIER_MAX_CLIENT_ORDER_ID_LEN:
            return self._reject(
                grant,
                native_id,
                "INVALID_ORDER_TAG",
                "client_order_id exceeds Tradier 255-character tag limit",
            )

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Tradier write operation {operation!r}"
        )

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        if price is not None and (not price.is_finite() or price <= Decimal("0")):
            return (
                "INVALID_ORDER_PRICE",
                f"Order price must be finite and > 0, got {price}",
            )
        if stop_price is not None and (not stop_price.is_finite() or stop_price <= Decimal("0")):
            return (
                "INVALID_STOP_PRICE",
                f"Stop price must be finite and > 0, got {stop_price}",
            )
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and (price % spec.tick_size) != Decimal("0"):
            return (
                "PRICE_TICK_MISMATCH",
                f"Order price {price} is not aligned to tick_size {spec.tick_size}",
            )
        if stop_price is not None and (stop_price % spec.tick_size) != Decimal("0"):
            return (
                "STOP_TICK_MISMATCH",
                f"Stop price {stop_price} is not aligned to tick_size {spec.tick_size}",
            )
        return None

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        wire_acct = self._resolve_wire_account_id(native_id.account_id)
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                f"[{self.route}] Official Tradier Brokerage API does not support post_only orders",
            )

        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
            spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
            qty_int = resolve_order_quantity_int(request, spec, market_type=self._market_type)
            trd_type = map_tradier_single_order_type(request)
            trd_dur = map_tradier_duration(request)
            coid = request.client_order_id or native_id.client_order_id
            explicit_tag = str(ext.get("tag")).strip() if ext.get("tag") is not None else None
            tag_str = derive_tradier_order_tag(coid, explicit_tag=explicit_tag)
            trd_side = (
                map_tradier_option_side(request)
                if self._market_type == "OPT"
                else map_tradier_equity_side(request)
            )
        except (
            UnsupportedQuantityConversionError,
            CapabilityNotSupportedError,
            ContractError,
        ) as exc:
            return self._reject(grant, native_id, "INVALID_ORDER_PARAMETER", exc)

        existing_active = self.lookup_tracked_order(
            client_order_id=coid, account_id=native_id.account_id
        )
        if existing_active is None and tag_str and tag_str != coid:
            existing_active = self.lookup_tracked_order(
                client_order_id=tag_str, account_id=native_id.account_id
            )
        if existing_active is not None and existing_active.status in _ACTIVE_STATUSES:
            return self._reject(
                grant,
                native_id,
                "DUPLICATE_CLIENT_ORDER_ID",
                f"Active order {existing_active.order_id} already uses client_order_id {coid!r}",
            )

        stop_px = request.stop_price
        if stop_px is None and ext.get("stop_price") is not None:
            stop_px = to_decimal(ext.get("stop_price"), "0")
        if trd_type in {"limit", "stop_limit"} and (
            request.price is None or request.price <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "MISSING_LIMIT_PRICE",
                f"{trd_type} order requires price > 0",
            )
        if trd_type in {"stop", "stop_limit"} and (stop_px is None or stop_px <= Decimal("0")):
            return self._reject(
                grant,
                native_id,
                "MISSING_STOP_PRICE",
                f"{trd_type} order requires stop_price > 0",
            )

        px_err = self._validate_price_against_spec(request.price, stop_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        with self._feed.track_wire_entry() as wire_state:
            try:
                if self._market_type == "OPT":
                    resp = self._feed.place_option_order(
                        option_symbol=canon_sym,
                        side=trd_side,
                        quantity=qty_int,
                        order_type=trd_type,
                        duration=trd_dur,
                        price=request.price,
                        stop=stop_px,
                        tag=tag_str,
                        account_id=wire_acct,
                        client_order_id=coid,
                    )
                else:
                    resp = self._feed.place_equity_order(
                        symbol=canon_sym,
                        side=trd_side,
                        quantity=qty_int,
                        order_type=trd_type,
                        duration=trd_dur,
                        price=request.price,
                        stop=stop_px,
                        tag=tag_str,
                        account_id=wire_acct,
                        client_order_id=coid,
                    )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_ORDER_PARAMETER", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        rows = extract_tradier_order_rows(payload)
        order_row = rows[0] if rows else {}
        oid = _clean_id(order_row.get("id"))
        if oid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_ORDER_ID",
                "Tradier place_order response omitted order.id",
            )

        eff_unit: QuantityUnit = "contracts" if self._market_type == "OPT" else "shares"
        # CRITICAL: Tradier `{"order": {"id": ..., "status": "ok"}}` is SUBMITTED, never FILLED!
        snap = project_tradier_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=Decimal(qty_int),
            fallback_quantity_unit=eff_unit,
            fallback_price=request.price,
            fallback_stop_price=stop_px,
            fallback_duration=trd_dur,
            fallback_native_order_type=trd_type,
            fallback_filled_qty=Decimal("0"),
            position_effect=request.position_effect,
            force_status=OrderLifecycleStatus.SUBMITTED,
            is_place_ack=True,
        )
        self._record_tracked_order(
            oid_str=oid,
            coid_str=coid,
            tag_str=tag_str,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        wire_acct = self._resolve_wire_account_id(native_id.account_id)
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "ORDER_NOT_FOUND",
                "Tradier Change Order requires order_id (or tracked client_order_id)",
            )

        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "INVALID_SYMBOL", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is None:
            # Cold-start recovery: perform an idempotent read of the remote order so we never
            # silently downgrade `gtc`, `stop_limit`, or multileg `debit`/`credit` attributes.
            try:
                q_resp = self._feed.query_order(
                    canon_sym, target_oid, account_id=wire_acct, include_tags=True
                )
                q_raw = q_resp.get_input_data()
                if isinstance(q_raw, Mapping) and is_tradier_payload_error(q_raw):
                    q_err = classify_tradier_error(q_raw, binding=self._feed.credential_binding)
                    if q_err is not None and q_err.code == "ORDER_NOT_FOUND":
                        return self._reject(grant, native_id, "ORDER_NOT_FOUND", q_err.message)
                elif isinstance(q_raw, Mapping) and extract_tradier_order_rows(q_raw):
                    eff_u: QuantityUnit = (
                        "contracts" if self._market_type == "OPT" else "shares"
                    )
                    prior = project_tradier_order_snapshot(
                        q_raw,
                        route=self.route,
                        account_id=native_id.account_id,
                        codec=self._codec,
                        symbol_fallback=canon_sym,
                        fallback_order_id=target_oid,
                        fallback_quantity_unit=eff_u,
                    )
            except RequestFailedError as q_exc:
                q_extracted = extract_tradier_error_from_exception(
                    q_exc, binding=self._feed.credential_binding
                )
                if q_extracted is not None and q_extracted.code == "ORDER_NOT_FOUND":
                    return self._reject(grant, native_id, "ORDER_NOT_FOUND", q_extracted.message)
            except Exception:
                prior = None

        if prior is not None and prior.symbol != canon_sym:
            return self._reject(
                grant,
                native_id,
                "ORDER_SYMBOL_MISMATCH",
                f"Amend symbol {canon_sym!r} != order symbol {prior.symbol!r}",
            )
        if prior is not None:
            term_code = _terminal_order_rejection_code(prior.status)
            if term_code is not None:
                return self._reject(
                    grant,
                    native_id,
                    term_code,
                    f"Order {target_oid} is already {prior.status.value} and cannot be modified",
                )

        # Official Tradier Change Order (`PUT /accounts/{id}/orders/{order_id}`) forbids
        # modifying `quantity` ("quantity: No — cancel and place a new order instead").
        if request.new_quantity is not None and (
            prior is None or request.new_quantity != prior.quantity
        ):
            return self._reject(
                grant,
                native_id,
                "AMEND_QUANTITY_UNSUPPORTED",
                "Official Tradier Change Order (PUT /orders/{id}) does not support modifying "
                "quantity; cancel and place a new order instead.",
            )

        ext = request.venue_extensions
        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None

        if request.new_price is not None and (
            not request.new_price.is_finite() or request.new_price <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "INVALID_ORDER_PRICE",
                f"Amended price must be finite and > 0, got {request.new_price}",
            )
        eff_price = (
            request.new_price
            if request.new_price is not None
            else (prior.price if prior is not None else None)
        )
        new_stop: Decimal | None = None
        if ext.get("new_stop_price") is not None:
            if isinstance(ext["new_stop_price"], float | bool):
                return self._reject(
                    grant,
                    native_id,
                    "INVALID_STOP_PRICE",
                    "new_stop_price forbids binary float or bool",
                )
            try:
                new_stop = to_decimal(ext["new_stop_price"], default=None)
            except ContractError as stop_exc:
                return self._reject(grant, native_id, "INVALID_STOP_PRICE", stop_exc)
            if new_stop <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "INVALID_STOP_PRICE",
                    f"Amended stop_price must be > 0, got {new_stop}",
                )
        elif prior is not None and prior.venue_extensions.get("stop_price") is not None:
            new_stop = to_decimal(prior.venue_extensions["stop_price"], "0")

        px_err = self._validate_price_against_spec(eff_price, new_stop, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        prior_native_type = (
            str(prior.venue_extensions.get("native_order_type") or "").strip().lower()
            if prior is not None
            else ""
        )
        raw_otype = (
            str(
                ext.get("new_order_type")
                or prior_native_type
                or (prior.order_type.value if prior is not None else "limit")
            )
            .strip()
            .lower()
        )
        otype_alias = {
            "stop_market": "stop",
        }
        trd_type = otype_alias.get(raw_otype, raw_otype)
        if trd_type not in {"market", "limit", "stop", "stop_limit", "debit", "credit"}:
            return self._reject(
                grant,
                native_id,
                "INVALID_ORDER_PARAMETER",
                f"Unsupported Tradier Change Order type {trd_type!r}",
            )
        if trd_type in {"limit", "stop_limit", "debit", "credit"} and (
            eff_price is None or eff_price <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "MISSING_LIMIT_PRICE",
                f"{trd_type} Change Order requires price > 0",
            )
        if trd_type in {"stop", "stop_limit"} and (
            new_stop is None or new_stop <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "MISSING_STOP_PRICE",
                f"{trd_type} Change Order requires stop_price > 0",
            )
        trd_dur = (
            str(
                ext.get("duration")
                or (prior.venue_extensions.get("duration") if prior is not None else "day")
                or "day"
            )
            .strip()
            .lower()
        )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    order_id=target_oid,
                    order_type=trd_type,
                    duration=trd_dur,
                    price=eff_price,
                    stop=new_stop,
                    account_id=wire_acct,
                    symbol=canon_sym,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_ORDER_PARAMETER", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, account_id=native_id.account_id)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        eff_unit: QuantityUnit = (
            prior.quantity_unit
            if prior is not None
            else ("contracts" if self._market_type == "OPT" else "shares")
        )
        snap = project_tradier_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=_map_order_type(trd_type, prior.order_type if prior else None),
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=eff_unit,
            fallback_price=eff_price,
            fallback_stop_price=new_stop,
            fallback_duration=trd_dur,
            fallback_native_order_type=trd_type,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=prior.status if prior is not None else OrderLifecycleStatus.OPEN,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("tag") or "") or None,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        wire_acct = self._resolve_wire_account_id(native_id.account_id)
        raw_oid = _clean_id(request.order_id)
        target_oid = (
            self.lookup_venue_order_id(raw_oid, account_id=native_id.account_id) or raw_oid
            if raw_oid
            else (
                self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
                if request.client_order_id
                else None
            )
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "ORDER_NOT_FOUND",
                "Tradier cancel_order requires order_id (or tracked client_order_id)",
            )

        cancel_canon: str | None = None
        if request.symbol and request.symbol.strip():
            try:
                cancel_canon = self._codec.to_canonical_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "INVALID_SYMBOL", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is None and cancel_canon is not None:
            try:
                q_resp = self._feed.query_order(
                    cancel_canon, target_oid, account_id=wire_acct, include_tags=True
                )
                q_raw = q_resp.get_input_data()
                if isinstance(q_raw, Mapping) and is_tradier_payload_error(q_raw):
                    q_err = classify_tradier_error(q_raw, binding=self._feed.credential_binding)
                    if q_err is not None and q_err.code == "ORDER_NOT_FOUND":
                        return self._reject(grant, native_id, "ORDER_NOT_FOUND", q_err.message)
                elif isinstance(q_raw, Mapping) and extract_tradier_order_rows(q_raw):
                    eff_u: QuantityUnit = (
                        "contracts" if self._market_type == "OPT" else "shares"
                    )
                    prior = project_tradier_order_snapshot(
                        q_raw,
                        route=self.route,
                        account_id=native_id.account_id,
                        codec=self._codec,
                        symbol_fallback=cancel_canon,
                        fallback_order_id=target_oid,
                        fallback_quantity_unit=eff_u,
                    )
            except RequestFailedError as q_exc:
                q_extracted = extract_tradier_error_from_exception(
                    q_exc, binding=self._feed.credential_binding
                )
                if q_extracted is not None and q_extracted.code == "ORDER_NOT_FOUND":
                    return self._reject(grant, native_id, "ORDER_NOT_FOUND", q_extracted.message)
            except Exception:
                prior = None

        if prior is not None and cancel_canon is not None and cancel_canon != prior.symbol:
            return self._reject(
                grant,
                native_id,
                "ORDER_SYMBOL_MISMATCH",
                f"Cancel symbol {cancel_canon!r} != tracked order symbol {prior.symbol!r}",
            )
        if prior is not None:
            term_code = _terminal_order_rejection_code(prior.status)
            if term_code is not None:
                return self._reject(
                    grant,
                    native_id,
                    term_code,
                    f"Order {target_oid} is already {prior.status.value}",
                )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order(
                    request.symbol,
                    target_oid,
                    account_id=wire_acct,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_ORDER_PARAMETER", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, account_id=native_id.account_id)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        default_sym = "AAPL261218C00200000" if self._market_type == "OPT" else "AAPL"
        sym_fb = prior.symbol if prior is not None else (request.symbol or default_sym)
        eff_unit: QuantityUnit = (
            prior.quantity_unit
            if prior is not None
            else ("contracts" if self._market_type == "OPT" else "shares")
        )
        snap = project_tradier_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=eff_unit,
            fallback_price=prior.price if prior is not None else None,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
            is_cancel_ack=True,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("tag") or "") or None,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            bound = inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        if bool(bound.arguments.get("preview", False)):
            return self._reject(
                grant,
                native_id,
                "PREVIEW_IS_READ_ONLY",
                "Order preview (preview=True) is a read-only operation; call preview_order()",
            )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", dec_exc)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        raw_snap: OrderSnapshot | None = None
        if raw_method.startswith("place_") or raw_method == "make_order":
            rows = extract_tradier_order_rows(payload)
            oid = _clean_id(rows[0].get("id")) if rows else None
            if oid is not None:
                default_sym = "AAPL261218C00200000" if self._market_type == "OPT" else "AAPL"
                sym_cand = str(
                    bound.arguments.get("option_symbol")
                    or bound.arguments.get("symbol")
                    or default_sym
                )
                if self._market_type == "OPT" and not sym_cand.endswith(("0", "5")):
                    legs = bound.arguments.get("legs")
                    if isinstance(legs, list | tuple) and legs and isinstance(legs[0], Mapping):
                        sym_cand = str(legs[0].get("option_symbol") or default_sym)
                eff_u: QuantityUnit = "contracts" if self._market_type == "OPT" else "shares"
                coid = (
                    str(bound.arguments.get("client_order_id") or bound.arguments.get("tag") or "")
                    .strip()
                    or native_id.client_order_id
                )
                raw_snap = project_tradier_order_snapshot(
                    payload,
                    route=self.route,
                    account_id=native_id.account_id,
                    codec=self._codec,
                    symbol_fallback=sym_cand,
                    fallback_order_id=oid,
                    client_order_id=coid,
                    fallback_quantity_unit=eff_u,
                    fallback_native_order_type=str(bound.arguments.get("order_type") or ""),
                    fallback_duration=str(bound.arguments.get("duration") or ""),
                    force_status=OrderLifecycleStatus.SUBMITTED,
                    is_place_ack=True,
                )
                self._record_tracked_order(
                    oid_str=oid,
                    coid_str=coid,
                    tag_str=str(bound.arguments.get("tag") or "") or None,
                    snap=raw_snap,
                    strategy_id=None,
                )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=raw_snap,
        )


def create_tradier_direct_write_provider(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> TradierDirectWriteProvider:
    """Generic factory for `TradierDirectWriteProvider`."""
    return TradierDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)


def create_tradier_stk_direct_write_provider(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> TradierDirectWriteProvider:
    """Factory bound to `TRADIER___STK.direct_write_provider_ref`."""
    return TradierDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)


def create_tradier_opt_direct_write_provider(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___OPT",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> TradierDirectWriteProvider:
    """Factory bound to `TRADIER___OPT.direct_write_provider_ref`."""
    return TradierDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
