"""Explicitly isolated local paper simulation mixin for `TradierLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- This module is ONLY active when `execution_backend == "local_paper"` (`environment == "paper"`).
- Official Tradier Paper Trading (`https://sandbox.tradier.com/v1`) runs through `venue_sandbox`
  over real HTTP REST, NEVER through this local mixin.
- Every snapshot emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so offline simulation is NEVER conflated with Tradier
  sandbox (`sandbox.tradier.com/v1`) or live brokerage (`api.tradier.com/v1`).
- Enforces official Tradier domain rules identically to `venue_sandbox` and `venue_live`:
  - No `IOC`/`FOK`, no `post_only`, `100` contract multiplier on `OPT`, and Change Order forbidding
    `quantity` modification.
  - Position-effect & short-sale accounting: `sell`/`sell_to_close` requires existing `LONG`
    inventory; `buy_to_cover`/`buy_to_close` requires existing `SHORT` inventory; `sell_short`/
    `sell_to_open` escrows 100% collateral + short sale proceeds against mark-to-market liability.
  - Supports `MARKET`, `LIMIT`, `STOP_MARKET`, and `STOP_LIMIT` trigger & BBO execution, plus
    cross-symbol `ORDER_SYMBOL_MISMATCH` checks on `amend_order` / `cancel_order`.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_tradier.normalization import (
    derive_tradier_order_tag,
    map_tradier_duration,
    map_tradier_equity_side,
    map_tradier_option_side,
    map_tradier_single_order_type,
    resolve_order_quantity_int,
    to_decimal,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_USD",
    "MAX_PAPER_FILL_HISTORY",
    "MAX_PAPER_TRACKED_ORDERS",
    "TradierPaperExecutionMixin",
]

MAX_PAPER_TRACKED_ORDERS = 4096
MAX_PAPER_FILL_HISTORY = 4096

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

DEFAULT_PAPER_REF_PRICES_USD: dict[str, str] = {
    "AAPL": "225.50",
    "MSFT": "428.00",
    "SPY": "585.20",
    "QQQ": "502.40",
    "NVDA": "138.60",
    "TSLA": "255.10",
    "AAPL261218C00200000": "32.40",
    "AAPL261218P00180000": "6.15",
    "SPY261218C00600000": "18.50",
    "SPY261218P00550000": "12.25",
}

_CLOSE_LONG_SIDES: frozenset[str] = frozenset({"sell", "sell_to_close"})
_CLOSE_SHORT_SIDES: frozenset[str] = frozenset({"buy_to_cover", "buy_to_close"})
_OPEN_SHORT_SIDES: frozenset[str] = frozenset({"sell_short", "sell_to_open"})


class TradierPaperExecutionMixin:
    """Deterministic USD local paper ledger isolated from `venue_sandbox` & `venue_live`."""

    descriptor: RouteDescriptor
    _market_type: str
    _lock: Any
    _initial_usd: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_short_escrow: dict[tuple[str, str], Decimal]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _paper_multiplier(self, symbol: str) -> Decimal:
        spec = self.get_instrument_spec(symbol)
        return spec.contract_multiplier if spec.contract_multiplier > Decimal("0") else Decimal("1")

    def _default_ref_price(self, canon: str) -> Decimal:
        fallback = "15.00" if self._market_type == "OPT" else "100.00"
        return to_decimal(DEFAULT_PAPER_REF_PRICES_USD.get(canon, fallback), fallback)

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        if account_id not in self._paper_balances:
            self._paper_balances[account_id] = {
                "free": self._initial_usd,
                "locked": Decimal("0"),
            }
        return self._paper_balances[account_id]

    def _prune_paper_history_locked(
        self,
        *,
        max_orders: int = MAX_PAPER_TRACKED_ORDERS,
        max_fills: int = MAX_PAPER_FILL_HISTORY,
    ) -> None:
        while len(self._paper_orders) > max_orders:
            evict_oid = next(
                (
                    oid
                    for oid, snap in self._paper_orders.items()
                    if snap.status not in ACTIVE_PAPER_STATUSES
                ),
                None,
            )
            if evict_oid is None:
                break
            ev_snap = self._paper_orders.pop(evict_oid)
            if ev_snap.client_order_id:
                ckey = (ev_snap.account_id, ev_snap.client_order_id)
                if self._paper_order_id_by_coid.get(ckey) == evict_oid:
                    self._paper_order_id_by_coid.pop(ckey, None)
        if len(self._paper_fills) > max_fills:
            del self._paper_fills[:-max_fills]

    def _release_paper_order_lock_locked(self, order_id: str) -> Decimal:
        locked_entry = self._paper_locked_by_oid.pop(order_id, None)
        if locked_entry is None:
            return Decimal("0")
        acct_id, locked_amt = locked_entry
        bal = self._ensure_paper_account_locked(acct_id)
        release = min(bal["locked"], locked_amt)
        bal["locked"] -= release
        bal["free"] += release
        return release

    def _pending_close_qty_locked(
        self,
        account_id: str,
        canon: str,
        target_sides: frozenset[str],
        *,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        total = Decimal("0")
        for o in self._paper_orders.values():
            if (
                o.account_id != account_id
                or o.symbol != canon
                or o.order_id == exclude_order_id
                or o.status not in ACTIVE_PAPER_STATUSES
            ):
                continue
            tside = str(o.venue_extensions.get("tradier_side") or "").strip().lower()
            if tside in target_sides:
                total += max(Decimal("0"), o.quantity - o.filled_quantity)
        return total

    def _short_escrow_share_locked(
        self, account_id: str, canon: str, close_qty: Decimal
    ) -> Decimal:
        pos = self._paper_positions.get((account_id, canon))
        escrow = self._paper_short_escrow.get((account_id, canon), Decimal("0"))
        if pos is None or pos.position_side != "SHORT" or pos.quantity <= Decimal("0"):
            return Decimal("0")
        if escrow <= Decimal("0"):
            return Decimal("0")
        ratio = min(Decimal("1"), close_qty / pos.quantity)
        return (escrow * ratio).quantize(Decimal("0.01"))

    def _compute_required_order_lock_locked(
        self,
        *,
        account_id: str,
        canon: str,
        side: OrderSide,
        trd_side: str,
        qty: Decimal,
        mult: Decimal,
        price: Decimal | None,
        stop_price: Decimal | None,
    ) -> Decimal:
        seeded = self._tickers.get(canon)
        if side == OrderSide.BUY:
            ref_px = (
                price
                or stop_price
                or ((seeded.ask_price or seeded.last_price) if seeded is not None else None)
                or self._default_ref_price(canon)
            )
            gross = (ref_px * qty * mult).quantize(Decimal("0.01"))
            if trd_side in _CLOSE_SHORT_SIDES:
                escrow_share = self._short_escrow_share_locked(account_id, canon, qty)
                return max(Decimal("0"), gross - escrow_share)
            return gross

        if trd_side in _OPEN_SHORT_SIDES:
            ref_px = (
                price
                or stop_price
                or ((seeded.bid_price or seeded.last_price) if seeded is not None else None)
                or self._default_ref_price(canon)
            )
            return (ref_px * qty * mult).quantize(Decimal("0.01"))

        return Decimal("0")

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        bal = self._ensure_paper_account_locked(order.account_id)
        mult = self._paper_multiplier(order.symbol)
        notional = (fill_price * fill_qty * mult).quantize(Decimal("0.01"))
        pos_key = (order.account_id, order.symbol)
        existing_pos = self._paper_positions.get(pos_key)
        trd_side = str(order.venue_extensions.get("tradier_side") or "").strip().lower()

        # Always release pre-trade order reservation back into `free` first
        self._release_paper_order_lock_locked(order.order_id)

        if order.side == OrderSide.BUY:
            if (
                trd_side in _CLOSE_SHORT_SIDES
                and existing_pos is not None
                and existing_pos.position_side == "SHORT"
                and existing_pos.quantity > Decimal("0")
            ):
                escrow_total = self._paper_short_escrow.get(pos_key, Decimal("0"))
                close_ratio = min(Decimal("1"), fill_qty / existing_pos.quantity)
                escrow_rel = (
                    escrow_total
                    if fill_qty >= existing_pos.quantity
                    else (escrow_total * close_ratio).quantize(Decimal("0.01"))
                )
                actual_rel = min(bal["locked"], escrow_rel)
                bal["locked"] -= actual_rel
                bal["free"] += actual_rel
                rem_escrow = max(Decimal("0"), escrow_total - actual_rel)
                if rem_escrow == Decimal("0"):
                    self._paper_short_escrow.pop(pos_key, None)
                else:
                    self._paper_short_escrow[pos_key] = rem_escrow
            bal["free"] -= notional
        else:
            if trd_side in _OPEN_SHORT_SIDES:
                # Short sale receives `+notional` proceeds, while both the proceeds and 100%
                # collateral from `free` are held in `locked` (`_paper_short_escrow`) until cover.
                collateral = min(bal["free"], notional)
                bal["free"] -= collateral
                escrow_add = collateral + notional
                bal["locked"] += escrow_add
                self._paper_short_escrow[pos_key] = (
                    self._paper_short_escrow.get(pos_key, Decimal("0")) + escrow_add
                )
            else:
                bal["free"] += notional

        signed_existing = Decimal("0")
        prev_avg = fill_price
        if existing_pos is not None:
            prev_avg = existing_pos.avg_entry_price or fill_price
            signed_existing = (
                existing_pos.quantity
                if existing_pos.position_side != "SHORT"
                else -existing_pos.quantity
            )
        delta = fill_qty if order.side == OrderSide.BUY else -fill_qty
        new_signed = signed_existing + delta

        new_side: Literal["LONG", "SHORT", "NET"]
        if new_signed == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
            self._paper_short_escrow.pop(pos_key, None)
        elif (signed_existing >= Decimal("0") and delta > Decimal("0")) or (
            signed_existing <= Decimal("0") and delta < Decimal("0")
        ):
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing) + abs(delta)
            new_avg = ((abs(signed_existing) * prev_avg) + (abs(delta) * fill_price)) / total_abs
        else:
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            new_avg = prev_avg if (signed_existing * new_signed) > Decimal("0") else fill_price

        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,
            quantity=abs(new_signed),
            quantity_unit=order.quantity_unit,
            avg_entry_price=new_avg if new_signed != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=Decimal("0"),
            strategy_id=order.strategy_id,
            observed_at_utc=now_utc,
            venue_extensions={
                "exchange": "TRADIER",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        if new_signed == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=OrderLifecycleStatus.FILLED,
            quantity=order.quantity,
            filled_quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=fill_price,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[filled_order.order_id] = filled_order

        fill_snap = FillSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=f"PAPER-TRD-{self._paper_seq:08d}",
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=fill_price,
            quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency="USD",
            strategy_id=order.strategy_id,
            occurred_at_utc=now_utc,
            venue_extensions={
                "exchange": "TRADIER",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_fills.append(fill_snap)
        self._prune_paper_history_locked()
        return filled_order, fill_snap, pos_snap

    def _try_trigger_and_fill_paper_order_locked(
        self,
        order: OrderSnapshot,
        ticker: TickerSnapshot,
        *,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot | None]:
        ask_px = (
            ticker.ask_price
            if (ticker.ask_price is not None and ticker.ask_price > Decimal("0"))
            else ticker.last_price
        )
        bid_px = (
            ticker.bid_price
            if (ticker.bid_price is not None and ticker.bid_price > Decimal("0"))
            else ticker.last_price
        )
        trigger_ref = ticker.last_price or (ask_px if order.side == OrderSide.BUY else bid_px)
        current = order

        if current.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
            triggered = bool(current.venue_extensions.get("stop_triggered", False))
            if not triggered:
                raw_sp = current.venue_extensions.get("stop_price")
                stop_px = to_decimal(raw_sp, "0") if raw_sp is not None else Decimal("0")
                if stop_px <= Decimal("0") or trigger_ref is None:
                    return current, None
                cond = (
                    trigger_ref >= stop_px
                    if current.side == OrderSide.BUY
                    else trigger_ref <= stop_px
                )
                if not cond:
                    return current, None
                current = OrderSnapshot(
                    route=current.route,
                    account_id=current.account_id,
                    symbol=current.symbol,
                    order_id=current.order_id,
                    client_order_id=current.client_order_id,
                    side=current.side,
                    order_type=current.order_type,
                    status=current.status,
                    quantity=current.quantity,
                    filled_quantity=current.filled_quantity,
                    quantity_unit=current.quantity_unit,
                    price=current.price,
                    avg_fill_price=current.avg_fill_price,
                    position_effect=current.position_effect,
                    strategy_id=current.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions={
                        **dict(current.venue_extensions),
                        "stop_triggered": True,
                    },
                )
                self._paper_orders[current.order_id] = current

        if current.order_type in {OrderType.MARKET, OrderType.STOP_MARKET}:
            mkt_px = ask_px if current.side == OrderSide.BUY else bid_px
            if mkt_px is None or mkt_px <= Decimal("0"):
                return current, None
            if current.side == OrderSide.BUY:
                # Re-verify that market surge did not exceed free + reserved lock
                bal = self._ensure_paper_account_locked(current.account_id)
                mult = self._paper_multiplier(current.symbol)
                needed = (mkt_px * current.quantity * mult).quantize(Decimal("0.01"))
                reserved = self._paper_locked_by_oid.get(
                    current.order_id, (current.account_id, Decimal("0"))
                )[1]
                tside = str(current.venue_extensions.get("tradier_side") or "").strip().lower()
                escrow_sh = (
                    self._short_escrow_share_locked(
                        current.account_id, current.symbol, current.quantity
                    )
                    if tside in _CLOSE_SHORT_SIDES
                    else Decimal("0")
                )
                if bal["free"] + reserved + escrow_sh < needed:
                    return current, None
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=current,
                fill_price=mkt_px,
                fill_qty=current.quantity,
                now_utc=now_utc,
            )
            return f_ord, f_fill

        if current.price is not None:
            if current.side == OrderSide.BUY and ask_px is not None and current.price >= ask_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=current,
                    fill_price=min(current.price, ask_px),
                    fill_qty=current.quantity,
                    now_utc=now_utc,
                )
                return f_ord, f_fill
            if current.side == OrderSide.SELL and bid_px is not None and current.price <= bid_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=current,
                    fill_price=max(current.price, bid_px),
                    fill_qty=current.quantity,
                    now_utc=now_utc,
                )
                return f_ord, f_fill

        return current, None

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        now_utc = ticker.observed_at_utc
        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            f_ord, f_fill = self._try_trigger_and_fill_paper_order_locked(
                order, ticker, now_utc=now_utc
            )
            if f_fill is not None:
                events.append((f_ord.strategy_id, f_ord))
                events.append((f_fill.strategy_id, f_fill))
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message="Official Tradier Brokerage API does not support post_only orders",
            )

        try:
            canon = self.canonical_symbol(request.symbol)
            spec = self.get_instrument_spec(canon)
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
            TypeError,
        ) as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="INVALID_ORDER_PARAMETER",
                error_message=str(exc),
            )

        stop_px = request.stop_price
        if stop_px is None and ext.get("stop_price") is not None:
            stop_px = to_decimal(ext.get("stop_price"), "0")

        if trd_type in {"limit", "stop_limit"} and (
            request.price is None or request.price <= Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="MISSING_LIMIT_PRICE",
                error_message=f"{trd_type} order requires price > 0",
            )
        if trd_type in {"stop", "stop_limit"} and (stop_px is None or stop_px <= Decimal("0")):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="MISSING_STOP_PRICE",
                error_message=f"{trd_type} order requires stop_price > 0",
            )

        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="PRICE_TICK_MISMATCH",
                error_message=f"Price {request.price} not aligned to tick_size {spec.tick_size}",
            )
        if stop_px is not None and (stop_px % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="STOP_TICK_MISMATCH",
                error_message=f"Stop price {stop_px} not aligned to tick_size {spec.tick_size}",
            )

        with self._lock:
            dup_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
            if dup_oid is not None:
                dup_ord = self._paper_orders.get(dup_oid)
                if dup_ord is not None and dup_ord.status in ACTIVE_PAPER_STATUSES:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="DUPLICATE_CLIENT_ORDER_ID",
                        error_message=(
                            f"Active paper order {dup_oid} already uses client_order_id {coid!r}"
                        ),
                    )
            eff_qty = Decimal(qty_int)
            eff_unit: QuantityUnit = "contracts" if self._market_type == "OPT" else "shares"
            mult = (
                spec.contract_multiplier
                if spec.contract_multiplier > Decimal("0")
                else Decimal("1")
            )
            existing_pos = self._paper_positions.get((native_id.account_id, canon))

            # Enforce official Tradier position-effect inventory checks:
            # - `sell` / `sell_to_close` requires existing LONG shares/contracts
            # - `buy_to_cover` / `buy_to_close` requires existing SHORT shares/contracts
            if trd_side in _CLOSE_LONG_SIDES:
                long_qty = (
                    existing_pos.quantity
                    if (existing_pos is not None and existing_pos.position_side == "LONG")
                    else Decimal("0")
                )
                pending_long = self._pending_close_qty_locked(
                    native_id.account_id, canon, _CLOSE_LONG_SIDES
                )
                if (long_qty - pending_long) < eff_qty:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_POSITION_CLOSE",
                        error_message=(
                            f"Cannot {trd_side} {eff_qty} {canon}: available LONG position is "
                            f"{max(Decimal('0'), long_qty - pending_long)}"
                        ),
                    )
            elif trd_side in _CLOSE_SHORT_SIDES:
                short_qty = (
                    existing_pos.quantity
                    if (existing_pos is not None and existing_pos.position_side == "SHORT")
                    else Decimal("0")
                )
                pending_short = self._pending_close_qty_locked(
                    native_id.account_id, canon, _CLOSE_SHORT_SIDES
                )
                if (short_qty - pending_short) < eff_qty:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_POSITION_CLOSE",
                        error_message=(
                            f"Cannot {trd_side} {eff_qty} {canon}: available SHORT position is "
                            f"{max(Decimal('0'), short_qty - pending_short)}"
                        ),
                    )

            bal = self._ensure_paper_account_locked(native_id.account_id)
            required = self._compute_required_order_lock_locked(
                account_id=native_id.account_id,
                canon=canon,
                side=request.side,
                trd_side=trd_side,
                qty=eff_qty,
                mult=mult,
                price=request.price,
                stop_price=stop_px,
            )
            if required > Decimal("0") and bal["free"] < required:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="INSUFFICIENT_BUYING_POWER",
                    error_message=(
                        f"Insufficient paper USD buying power: free={bal['free']} < {required}"
                    ),
                )

            self._paper_seq += 1
            oid = f"PAPER-{self._paper_seq:08d}"
            now_utc = datetime.now(UTC)
            if required > Decimal("0"):
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            order_ext: dict[str, Any] = {
                "exchange": "TRADIER",
                "execution_backend": "local_paper",
                "simulated": True,
                "order_class": "option" if self._market_type == "OPT" else "equity",
                "native_order_type": trd_type,
                "tradier_side": trd_side,
                "duration": trd_dur,
                "tag": tag_str or "",
            }
            if stop_px is not None:
                order_ext["stop_price"] = str(stop_px)
                order_ext["stop_triggered"] = False

            snap = OrderSnapshot(
                route=self.descriptor.route_key,
                account_id=native_id.account_id,
                symbol=canon,
                order_id=oid,
                client_order_id=coid,
                side=request.side,
                order_type=request.order_type,
                status=OrderLifecycleStatus.OPEN,
                quantity=eff_qty,
                filled_quantity=Decimal("0"),
                quantity_unit=eff_unit,
                price=request.price,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=order_ext,
            )
            self._paper_orders[oid] = snap
            self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            seeded_tk = self._tickers.get(canon)
            fill_ev: FillSnapshot | None = None
            if seeded_tk is not None:
                snap, fill_ev = self._try_trigger_and_fill_paper_order_locked(
                    snap, seeded_tk, now_utc=now_utc
                )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=snap,
        )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        fill_ev: FillSnapshot | None = None
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_NOT_FOUND",
                    error_message="Target paper order not found for Change Order",
                )
            if request.symbol and request.symbol.strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_SYMBOL",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Amend symbol {req_canon!r} != tracked order symbol "
                            f"{existing.symbol!r}"
                        ),
                    )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_NOT_MODIFIABLE",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )
            if request.new_quantity is not None and request.new_quantity != existing.quantity:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="AMEND_QUANTITY_UNSUPPORTED",
                    error_message=(
                        "Official Tradier Change Order (PUT /orders/{id}) does not support "
                        "modifying quantity; cancel and place a new order instead."
                    ),
                )

            if request.new_price is not None and (
                not request.new_price.is_finite() or request.new_price <= Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="INVALID_ORDER_PRICE",
                    error_message=f"Amended price must be > 0, got {request.new_price}",
                )
            new_px = request.new_price if request.new_price is not None else existing.price
            ext = request.venue_extensions
            old_sp_raw = existing.venue_extensions.get("stop_price")
            new_stop: Decimal | None = None
            if ext.get("new_stop_price") is not None:
                if isinstance(ext["new_stop_price"], float | bool):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_STOP_PRICE",
                        error_message="new_stop_price forbids binary float or bool",
                    )
                try:
                    new_stop = to_decimal(ext["new_stop_price"], default=None)
                except ContractError as stop_exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_STOP_PRICE",
                        error_message=str(stop_exc),
                    )
                if new_stop <= Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_STOP_PRICE",
                        error_message=f"Amended stop_price must be > 0, got {new_stop}",
                    )
            elif old_sp_raw is not None:
                new_stop = to_decimal(old_sp_raw, "0")

            eff_otype = existing.order_type
            eff_native_type = str(
                existing.venue_extensions.get("native_order_type") or existing.order_type.value
            ).lower()
            if ext.get("new_order_type") is not None:
                raw_nt = str(ext["new_order_type"]).strip().lower()
                nt_map: dict[str, tuple[OrderType, str]] = {
                    "market": (OrderType.MARKET, "market"),
                    "limit": (OrderType.LIMIT, "limit"),
                    "stop": (OrderType.STOP_MARKET, "stop"),
                    "stop_market": (OrderType.STOP_MARKET, "stop"),
                    "stop_limit": (OrderType.STOP_LIMIT, "stop_limit"),
                }
                if raw_nt not in nt_map:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_ORDER_PARAMETER",
                        error_message=f"Unsupported paper Change Order type {raw_nt!r}",
                    )
                eff_otype, eff_native_type = nt_map[raw_nt]

            if eff_otype in {OrderType.LIMIT, OrderType.STOP_LIMIT} and (
                new_px is None or new_px <= Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="MISSING_LIMIT_PRICE",
                    error_message=f"{eff_native_type} order requires price > 0",
                )
            if eff_otype in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and (
                new_stop is None or new_stop <= Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="MISSING_STOP_PRICE",
                    error_message=f"{eff_native_type} order requires stop_price > 0",
                )

            spec = self.get_instrument_spec(existing.symbol)
            if new_px is not None and (new_px % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="PRICE_TICK_MISMATCH",
                    error_message=(
                        f"Amended price {new_px} not aligned to tick_size {spec.tick_size}"
                    ),
                )
            if new_stop is not None and (new_stop % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="STOP_TICK_MISMATCH",
                    error_message=(
                        f"Amended stop {new_stop} not aligned to tick_size {spec.tick_size}"
                    ),
                )

            mult = (
                spec.contract_multiplier
                if spec.contract_multiplier > Decimal("0")
                else Decimal("1")
            )
            trd_side = str(existing.venue_extensions.get("tradier_side") or "").strip().lower()
            required = self._compute_required_order_lock_locked(
                account_id=existing.account_id,
                canon=existing.symbol,
                side=existing.side,
                trd_side=trd_side,
                qty=existing.quantity,
                mult=mult,
                price=new_px,
                stop_price=new_stop,
            )
            prev_lock = self._paper_locked_by_oid.get(
                existing.order_id, (existing.account_id, Decimal("0"))
            )[1]
            bal = self._ensure_paper_account_locked(existing.account_id)
            if (bal["free"] + prev_lock) < required:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="INSUFFICIENT_BUYING_POWER",
                    error_message="Insufficient paper USD buying power for amended order",
                )
            self._release_paper_order_lock_locked(existing.order_id)
            if required > Decimal("0"):
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)

            new_ext = dict(existing.venue_extensions)
            new_ext["native_order_type"] = eff_native_type
            if new_stop is not None:
                new_ext["stop_price"] = str(new_stop)
                if ext.get("new_stop_price") is not None:
                    new_ext["stop_triggered"] = False
            if ext.get("duration") is not None:
                new_ext["duration"] = str(ext["duration"]).strip().lower()

            now_utc = datetime.now(UTC)
            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=eff_otype,
                status=existing.status,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=new_ext,
            )
            self._paper_orders[amended.order_id] = amended

            seeded_tk = self._tickers.get(amended.symbol)
            if seeded_tk is not None:
                amended, fill_ev = self._try_trigger_and_fill_paper_order_locked(
                    amended, seeded_tk, now_utc=now_utc
                )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=amended,
        )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_NOT_FOUND",
                    error_message="Target paper order not found for cancel_order",
                )
            if request.symbol and request.symbol.strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INVALID_SYMBOL",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Cancel symbol {req_canon!r} != tracked order symbol "
                            f"{existing.symbol!r}"
                        ),
                    )
            if existing.status == OrderLifecycleStatus.CANCELED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_ALREADY_CANCELED",
                    error_message="Order is already canceled",
                )
            if existing.status == OrderLifecycleStatus.FILLED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_ALREADY_FILLED",
                    error_message="Order is already filled",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_NOT_MODIFIABLE",
                    error_message=f"Order is already {existing.status.value}",
                )

            self._release_paper_order_lock_locked(existing.order_id)
            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[canceled.order_id] = canceled
            self._prune_paper_history_locked()
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
