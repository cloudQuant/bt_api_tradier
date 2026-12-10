"""Tradier Brokerage API v1 route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Supports both `TRADIER___STK` (US Equities & ETFs) and `TRADIER___OPT` (US Listed Options) with
strict 3-way environment & execution-backend separation:
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets official Tradier Production (`https://api.tradier.com/v1`, 120 req/min, real-time
     Market & Account WebSockets `wss://ws.tradier.com/v1/...`).
   - Requires `options['allow_production_write'] = 'true'` when `write_enabled=True` over a
     non-mock network transport.
   - Strictly refuses `venue_sandbox`, `local_paper`, or `sandbox.tradier.com`.
2. `environment='sandbox'` (`execution_backend='venue_sandbox'`):
   - Targets official Tradier Paper Trading (`https://sandbox.tradier.com/v1`, 60 req/min,
     15-minute delayed data, separate sandbox Bearer token & paper `account_id`, streaming
     disabled per official FAQ).
   - Strictly refuses `api.tradier.com` and never silently falls back to local simulation.
3. `environment='paper'` (`execution_backend='local_paper'` default, or `'venue_sandbox'` when a
   mock-transport `TradierRequestData` feed is injected):
   - `'local_paper'` uses the isolated deterministic USD ledger (`_paper_mixin.py`, explicitly
     tagged `execution_backend='local_paper'` and `simulated=True`).
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)

from bt_api_tradier._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES_USD,
    TradierPaperExecutionMixin,
)
from bt_api_tradier.containers import (
    TradierOptionContractData,
    TradierOrderBookData,
    TradierTickerData,
    compute_tradier_unit_avg_price,
    extract_tradier_balance_metrics,
    extract_tradier_history_trade_rows,
    extract_tradier_option_chain_rows,
    extract_tradier_order_rows,
    extract_tradier_position_rows,
    project_tradier_bar_snapshots,
    unwrap_tradier_items,
)
from bt_api_tradier.direct_write_provider import (
    TradierDirectWriteProvider,
    project_tradier_order_snapshot,
)
from bt_api_tradier.environment import TradierEnvironment, parse_tradier_environment
from bt_api_tradier.errors import (
    classify_tradier_error,
    is_tradier_payload_error,
    redact_tradier_sensitive_data,
)
from bt_api_tradier.feeds.option import TradierRequestDataOption
from bt_api_tradier.feeds.request_base import TradierRequestData
from bt_api_tradier.feeds.stock import TradierRequestDataStock
from bt_api_tradier.instrument_rules import project_tradier_instrument_rules
from bt_api_tradier.normalization import (
    clean_tradier_str,
    infer_tradier_history_trade_side,
    is_fill_after_cursor,
    parse_tradier_fills_cursor,
    parse_tradier_timestamp_utc,
    resolve_tradier_bar_endpoint,
    to_decimal,
)
from bt_api_tradier.symbol_codec import (
    TradierSymbolCodec,
    build_default_tradier_specs,
    is_occ_option_symbol,
    parse_occ_option_symbol,
)

__all__ = [
    "TradierLiveRouteDriver",
    "create_tradier_live_route_driver",
]

_K = TypeVar("_K")
_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512
_MAX_SPEC_CACHE = 2048


class TradierLiveRouteDriver(TradierPaperExecutionMixin):
    """`TRADIER___STK` & `TRADIER___OPT` driver (`RouteDriverPort` & `DirectWriteProviderPort`)."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: TradierRequestData | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type not in {"STK", "OPT"}:
            raise ContractError(f"[TRADIER] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "tradier-default"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False
        self._codec = TradierSymbolCodec(self._market_type)

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: TradierEnvironment = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "paper")
            )
            self._environment = parse_tradier_environment(env_str)

        if feed is not None and feed.environment != self._environment:
            raise ContractError(
                f"[TRADIER] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        if req_backend not in {"auto", "venue_live", "venue_sandbox", "local_paper"}:
            raise ContractError(
                f"[TRADIER] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', 'venue_sandbox', or 'local_paper'"
            )

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[TRADIER] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "venue_live"
        elif req_backend == "venue_sandbox":
            if self._environment == "live":
                raise ContractError(
                    "[TRADIER] execution_backend='venue_sandbox' is forbidden on environment='live'"
                )
            self._active_backend = "venue_sandbox"
        elif req_backend == "local_paper":
            if self._environment != "paper":
                raise ContractError(
                    f"[TRADIER] execution_backend='local_paper' requires environment='paper', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "local_paper"
        else:
            if self._environment == "live":
                self._active_backend = "venue_live"
            elif self._environment == "sandbox" or feed is not None:
                self._active_backend = "venue_sandbox"
            else:
                self._active_backend = "local_paper"

        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend in {"venue_live", "venue_sandbox"}
            creds = (
                self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
                if is_remote
                else {}
            )
            if (
                is_remote
                and "account_id" not in creds
                and self._account_id
                and not self._account_id.endswith("-default")
            ):
                creds["account_id"] = self._account_id

            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": self._market_type,
                "environment": self._environment,
                "allow_env_credentials": is_remote,
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            feed_kwargs.update(creds)
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = (
                TradierRequestDataOption(q, **feed_kwargs)
                if self._market_type == "OPT"
                else TradierRequestDataStock(q, **feed_kwargs)
            )

        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            self._feed.disconnect()
            raise ContractError(
                "[TRADIER] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: OrderedDict[str, InstrumentSpec] = OrderedDict(
            build_default_tradier_specs(self._market_type)
        )
        self._specs_fetched_at: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "300"), "300"))
        )
        self._direct_writer = TradierDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: OrderedDict[tuple[str, str], tuple[BarSnapshot, ...]] = OrderedDict()
        self._subscribed: set[str] = set()

        # Strictly isolated local paper USD ledger (`execution_backend == 'local_paper'` only)
        self._initial_usd: Decimal = to_decimal(
            self._options.get("initial_equity_usd", "100000"), "100000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_short_escrow: dict[tuple[str, str], Decimal] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend in {"venue_live", "venue_sandbox"}

    @property
    def environment(self) -> TradierEnvironment:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _resolve_wire_account_id(self, requested_account_id: str | None = None) -> str:
        if self._feed.account_id:
            return self._feed.account_id
        cand = str(requested_account_id or self._account_id or "").strip()
        if cand and not cand.endswith("-default"):
            return cand
        raise WriteAdmissionDeniedError(
            f"[{self.descriptor.route_key}] Missing Tradier account_id for account-scoped request"
        )

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] TradierLiveRouteDriver is already closed"
                )

    def _require_remote_credentials(self, method_name: str) -> None:
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing Tradier Bearer access_token for "
                f"{method_name} in environment={self._environment!r}"
            )

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            safe = redact_tradier_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(self, resp: Any, *, reason: str) -> Mapping[str, Any]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_mapping")
        if is_tradier_payload_error(payload):
            classified = classify_tradier_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] Tradier auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "TRADIER_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[_K, _T],
        key: _K,
        value: _T,
        *,
        max_entries: int = _MAX_SNAPSHOT_CACHE,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > max_entries:
            cache.popitem(last=False)

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self.canonical_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        canon = self.canonical_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    @staticmethod
    def _canonical_bar_key(canon_symbol: str, timeframe: str) -> tuple[str, str]:
        ep_kind, native_iv = resolve_tradier_bar_endpoint(timeframe)
        return canon_symbol, f"{ep_kind}:{native_iv}"

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        canon = self.canonical_symbol(book.symbol)
        for px, sz in (*book.bids, *book.asks):
            if px <= Decimal("0") or sz <= Decimal("0"):
                raise ContractError(
                    f"[{self.descriptor.route_key}] OrderBook levels must be > 0 on {canon}"
                )
        for i in range(len(book.bids) - 1):
            if book.bids[i][0] < book.bids[i + 1][0]:
                raise ContractError(
                    f"[{self.descriptor.route_key}] Unsorted bids on {canon}"
                )
        for i in range(len(book.asks) - 1):
            if book.asks[i][0] > book.asks[i + 1][0]:
                raise ContractError(
                    f"[{self.descriptor.route_key}] Unsorted asks on {canon}"
                )
        if book.bids and book.asks and book.bids[0][0] >= book.asks[0][0]:
            raise ContractError(
                f"[{self.descriptor.route_key}] Crossed BBO on {canon}: "
                f"{book.bids[0][0]} >= {book.asks[0][0]}"
            )
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=book.bids,
            asks=book.asks,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        canon = self.canonical_symbol(symbol)
        bar_key = self._canonical_bar_key(canon, timeframe)
        with self._lock:
            self._cache_put_locked(self._bars, bar_key, tuple(bars))

    def seed_balances(self, balances: Sequence[BalanceSnapshot]) -> None:
        with self._lock:
            for b in balances:
                if b.currency.upper() == "USD":
                    acct = b.account_id or self._account_id
                    self._paper_balances[acct] = {
                        "free": b.available,
                        "locked": b.locked,
                    }

    def seed_positions(self, positions: Sequence[PositionSnapshot]) -> None:
        with self._lock:
            self._paper_positions.clear()
            self._paper_short_escrow.clear()
            for p in positions:
                acct = p.account_id or self._account_id
                canon = self.canonical_symbol(p.symbol)
                self._paper_positions[(acct, canon)] = PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=acct,
                    symbol=canon,
                    position_side=p.position_side,
                    quantity=p.quantity,
                    quantity_unit=p.quantity_unit,
                    avg_entry_price=p.avg_entry_price,
                    mark_price=p.mark_price,
                    unrealized_pnl=p.unrealized_pnl,
                    strategy_id=p.strategy_id,
                    observed_at_utc=p.observed_at_utc,
                    venue_extensions=dict(p.venue_extensions),
                )

    def load_instrument_specs(
        self, payload: Mapping[str, Any] | Sequence[Mapping[str, Any]]
    ) -> int:
        projected = project_tradier_instrument_rules(payload, market_type=self._market_type)
        now_mono = time.monotonic()
        with self._lock:
            for sp in projected:
                canon = sp.instrument_id.canonical_symbol
                self._specs[canon] = sp
                self._specs.move_to_end(canon)
                self._specs_fetched_at[canon] = now_mono
            while len(self._specs) > _MAX_SPEC_CACHE:
                ev_sym, _ = self._specs.popitem(last=False)
                self._specs_fetched_at.pop(ev_sym, None)
        return len(projected)

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 members)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                f"[{self.descriptor.route_key}] Official Tradier Brokerage API provides no bulk "
                "cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] place_order requires OrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] amend_order requires AmendOrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(
                    f"[{self.descriptor.route_key}] cancel_order requires CancelOrderRequest"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend and self._feed.has_credentials():
            now_mono = time.monotonic()
            with self._lock:
                fetched_at = self._specs_fetched_at.get(canon)
                fresh = (
                    not force_refresh
                    and fetched_at is not None
                    and (now_mono - fetched_at) < self._specs_ttl_sec
                    and canon in self._specs
                )
            if not fresh and force_refresh:
                resp = self._call_remote_read(
                    "instrument_spec_unavailable",
                    lambda: self._feed.get_quotes(canon, greeks=(self._market_type == "OPT")),
                )
                payload = self._unwrap_remote_payload(resp, reason="instrument_spec_unavailable")
                self.load_instrument_specs(payload)
            elif not fresh and canon not in self._specs:
                with contextlib.suppress(Exception):
                    resp = self._feed.get_quotes(canon, greeks=(self._market_type == "OPT"))
                    payload = self._unwrap_remote_payload(
                        resp, reason="instrument_spec_unavailable"
                    )
                    self.load_instrument_specs(payload)

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                return existing
            if self._market_type == "OPT":
                _ = parse_occ_option_symbol(canon)
                fallback = InstrumentSpec(
                    instrument_id=self._codec.to_instrument_id(canon),
                    native_quantity_unit="contracts",
                    tick_size=Decimal("0.01"),
                    lot_size=Decimal("1"),
                    min_qty=Decimal("1"),
                    contract_multiplier=Decimal("100"),
                )
            else:
                fallback = InstrumentSpec(
                    instrument_id=self._codec.to_instrument_id(canon),
                    native_quantity_unit="shares",
                    tick_size=Decimal("0.01"),
                    lot_size=Decimal("1"),
                    min_qty=Decimal("1"),
                    contract_multiplier=Decimal("1"),
                )
            self._specs[canon] = fallback
            self._specs.move_to_end(canon)
            while len(self._specs) > _MAX_SPEC_CACHE:
                ev_sym, _ = self._specs.popitem(last=False)
                self._specs_fetched_at.pop(ev_sym, None)
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_quotes(
                    canon,
                    greeks=(self._market_type == "OPT"),
                    include_lot_size=(self._market_type == "STK"),
                ),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = TradierTickerData(
                payload, canon, self._market_type, has_been_json_encoded=True
            )
            decs = container.extract_decimals_usd()
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"ticker_empty:{canon}")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        default_px = "15.00" if self._market_type == "OPT" else "100.00"
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES_USD.get(canon, default_px), default_px)
        default_sz = Decimal("10") if self._market_type == "OPT" else Decimal("100")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=default_sz,
            ask_size=default_sz,
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 1) -> OrderBookSnapshot:
        """Return Level-1 NBBO Top-of-Book (`Tradier offers Level 1 data only` per official FAQ)."""
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[TRADIER] depth must be a positive integer, got {depth!r}")
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_quotes(
                    canon,
                    include_lot_size=(self._market_type == "STK"),
                ),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = TradierOrderBookData(
                payload, canon, self._market_type, has_been_json_encoded=True
            )
            bids, asks = ob.extract_decimal_levels()
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids[:1],
                asks=asks[:1],
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[: depth],
                asks=seeded.asks[: depth],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        default_sz = Decimal("10") if self._market_type == "OPT" else Decimal("100")
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or default_sz),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or default_sz),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[TRADIER] limit must be a positive integer, got {limit!r}")
        canon = self.canonical_symbol(symbol)
        bar_key = self._canonical_bar_key(canon, timeframe)

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars")
            resp = self._call_remote_read(
                "bars_unavailable",
                lambda: self._feed.get_kline(canon, timeframe, count=limit),
            )
            payload = self._unwrap_remote_payload(resp, reason="bars_unavailable")
            bars = project_tradier_bar_snapshots(
                payload,
                route=self.descriptor.route_key,
                symbol=canon,
                timeframe=timeframe,
            )
            sliced = bars[-min(limit, 5000) :]
            with self._lock:
                self._cache_put_locked(self._bars, bar_key, sliced)
            return sliced

        with self._lock:
            seeded = self._bars.get(bar_key)
        if seeded is not None:
            return seeded[-min(limit, 5000) :]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances")
            wire_acct = self._resolve_wire_account_id(account_id)
            resp = self._call_remote_read(
                "balances_unavailable",
                lambda: self._feed.get_balance(account_id=wire_acct),
            )
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_tradier_balance_metrics(payload)
            bp_key = (
                "option_buying_power" if self._market_type == "OPT" else "stock_buying_power"
            )
            avail = to_decimal(metrics[bp_key], "0")
            locked = to_decimal(metrics["used_margin"], "0")
            total_eq = to_decimal(metrics["total_equity"], "0")
            total = max(total_eq, avail + locked)
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency="USD",
                    total=total,
                    available=avail,
                    locked=locked,
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "TRADIER",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "brokerage_account_number": str(
                            metrics["account_number"] or wire_acct
                        ),
                        "account_type": str(metrics["account_type"]),
                        "total_equity": str(metrics["total_equity"]),
                        "total_cash": str(metrics["total_cash"]),
                        "stock_buying_power": str(metrics["stock_buying_power"]),
                        "option_buying_power": str(metrics["option_buying_power"]),
                        "day_trade_buying_power": str(metrics["day_trade_buying_power"]),
                        "market_value": str(metrics["market_value"]),
                        "open_pl": str(metrics["open_pl"]),
                        "close_pl": str(metrics["close_pl"]),
                    },
                ),
            )

        with self._lock:
            bal = self._ensure_paper_account_locked(account_id)
            free = bal["free"]
            locked = bal["locked"]
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency="USD",
                total=free + locked,
                available=free,
                locked=locked,
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "TRADIER",
                    "environment": "paper",
                    "execution_backend": "local_paper",
                    "simulated": True,
                },
            ),
        )

    def _mark_paper_position_locked(self, p: PositionSnapshot) -> PositionSnapshot:
        tk = self._tickers.get(p.symbol)
        mark_px = (
            (tk.last_price or tk.bid_price or tk.ask_price)
            if tk is not None
            else (p.mark_price or p.avg_entry_price)
        )
        if mark_px is None or mark_px <= Decimal("0"):
            return p
        mult = self._paper_multiplier(p.symbol)
        upnl = Decimal("0")
        if p.avg_entry_price is not None and p.avg_entry_price > Decimal("0"):
            diff = (
                (mark_px - p.avg_entry_price)
                if p.position_side != "SHORT"
                else (p.avg_entry_price - mark_px)
            )
            upnl = (diff * p.quantity * mult).quantize(Decimal("0.01"))
        return PositionSnapshot(
            route=p.route,
            account_id=p.account_id,
            symbol=p.symbol,
            position_side=p.position_side,
            quantity=p.quantity,
            quantity_unit=p.quantity_unit,
            avg_entry_price=p.avg_entry_price,
            mark_price=mark_px,
            unrealized_pnl=upnl,
            strategy_id=p.strategy_id,
            observed_at_utc=tk.observed_at_utc if tk is not None else p.observed_at_utc,
            venue_extensions=dict(p.venue_extensions),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        usd = balances[0]
        raw_eq = usd.venue_extensions.get("total_equity")
        if raw_eq is not None:
            equity = to_decimal(raw_eq, "0")
        elif self._active_backend == "local_paper":
            with self._lock:
                net_mv = Decimal("0")
                for p in self._paper_positions.values():
                    if p.account_id != account_id:
                        continue
                    marked = self._mark_paper_position_locked(p)
                    px = marked.mark_price or marked.avg_entry_price or Decimal("0")
                    mult = self._paper_multiplier(marked.symbol)
                    mv = (marked.quantity * px * mult).quantize(Decimal("0.01"))
                    net_mv += -mv if marked.position_side == "SHORT" else mv
            equity = usd.total + net_mv
        else:
            equity = usd.total
        ext: dict[str, Any] = {
            "exchange": "TRADIER",
            "environment": self._environment,
            "execution_backend": self._active_backend,
        }
        for k in (
            "brokerage_account_number",
            "account_type",
            "total_cash",
            "stock_buying_power",
            "option_buying_power",
            "open_pl",
            "close_pl",
        ):
            if k in usd.venue_extensions:
                ext[k] = usd.venue_extensions[k]
        if self._active_backend == "local_paper":
            ext["simulated"] = True
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency="USD",
            equity=equity,
            available_margin=usd.available,
            used_margin=usd.locked,
            observed_at_utc=usd.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions")
            wire_acct = self._resolve_wire_account_id(account_id)
            resp = self._call_remote_read(
                "positions_unavailable",
                lambda: self._feed.get_positions(account_id=wire_acct),
            )
            payload = self._unwrap_remote_payload(resp, reason="positions_unavailable")
            rows = extract_tradier_position_rows(payload)
            if not rows:
                return ()
            out: list[PositionSnapshot] = []
            want_opt = self._market_type == "OPT"
            unit: QuantityUnit = "contracts" if want_opt else "shares"
            default_mult = Decimal("100") if want_opt else Decimal("1")
            mult_by_sym: dict[str, Decimal] = {}
            now_utc = datetime.now(UTC)

            for row in rows:
                raw_sym = clean_tradier_str(row.get("symbol"), upper=True) or ""
                if not raw_sym:
                    continue
                is_opt = is_occ_option_symbol(raw_sym)
                if is_opt != want_opt:
                    continue
                try:
                    canon = self.canonical_symbol(raw_sym)
                except ContractError:
                    continue
                signed_qty = to_decimal(row.get("quantity"), "0")
                if signed_qty == Decimal("0"):
                    continue
                side: Literal["LONG", "SHORT"] = (
                    "LONG" if signed_qty > Decimal("0") else "SHORT"
                )
                raw_csize = row.get("contract_size")
                csize_dec = to_decimal(raw_csize, "0") if raw_csize is not None else Decimal("0")
                row_mult = csize_dec if (want_opt and csize_dec > Decimal("0")) else default_mult
                mult_by_sym[canon] = row_mult
                cost_basis = to_decimal(row.get("cost_basis"), "0")
                avg_px = compute_tradier_unit_avg_price(
                    cost_basis=cost_basis,
                    quantity=signed_qty,
                    symbol=canon,
                    contract_multiplier=row_mult,
                )
                acq_dt = clean_tradier_str(row.get("date_acquired"))
                obs_utc = parse_tradier_timestamp_utc(acq_dt) if acq_dt else now_utc
                pos_ext: dict[str, Any] = {
                    "exchange": "TRADIER",
                    "environment": self._environment,
                    "execution_backend": self._active_backend,
                    "position_id": clean_tradier_str(row.get("id")) or "",
                    "cost_basis_usd": str(cost_basis),
                }
                if want_opt:
                    pos_ext["contract_multiplier"] = str(row_mult)
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,
                        quantity=abs(signed_qty),
                        quantity_unit=unit,
                        avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                        mark_price=None,
                        unrealized_pnl=None,
                        observed_at_utc=obs_utc,
                        venue_extensions=pos_ext,
                    )
                )
            if out and self._options.get("enrich_position_marks", "").strip().lower() in {
                "1",
                "true",
                "yes",
            }:
                with contextlib.suppress(Exception):
                    q_resp = self._feed.get_quotes([p.symbol for p in out])
                    q_raw = self._unwrap_remote_payload(q_resp, reason="position_marks")
                    marks_by_sym: dict[str, Decimal] = {}
                    for q_row in unwrap_tradier_items(
                        q_raw, outer_key="quotes", inner_key="quote"
                    ):
                        q_sym = clean_tradier_str(q_row.get("symbol"), upper=True) or ""
                        if not q_sym:
                            continue
                        try:
                            q_canon = self.canonical_symbol(q_sym)
                        except ContractError:
                            continue
                        tk_c = TradierTickerData(
                            q_row, q_sym, self._market_type, has_been_json_encoded=True
                        )
                        q_decs = tk_c.extract_decimals_usd()
                        mk = q_decs["last_price"] or q_decs["bid_price"] or q_decs["ask_price"]
                        if mk is not None and mk > Decimal("0"):
                            marks_by_sym[q_canon] = mk
                    if marks_by_sym:
                        enriched: list[PositionSnapshot] = []
                        for p in out:
                            mk_px = marks_by_sym.get(p.symbol)
                            if mk_px is None:
                                enriched.append(p)
                                continue
                            p_mult = mult_by_sym.get(p.symbol, default_mult)
                            upnl: Decimal | None = None
                            if p.avg_entry_price is not None and p.avg_entry_price > Decimal("0"):
                                diff = (
                                    (mk_px - p.avg_entry_price)
                                    if p.position_side != "SHORT"
                                    else (p.avg_entry_price - mk_px)
                                )
                                upnl = (diff * p.quantity * p_mult).quantize(Decimal("0.01"))
                            enriched.append(
                                PositionSnapshot(
                                    route=p.route,
                                    account_id=p.account_id,
                                    symbol=p.symbol,
                                    position_side=p.position_side,
                                    quantity=p.quantity,
                                    quantity_unit=p.quantity_unit,
                                    avg_entry_price=p.avg_entry_price,
                                    mark_price=mk_px,
                                    unrealized_pnl=upnl,
                                    strategy_id=p.strategy_id,
                                    observed_at_utc=p.observed_at_utc,
                                    venue_extensions=dict(p.venue_extensions),
                                )
                            )
                        out = enriched
            return tuple(out)

        with self._lock:
            return tuple(
                self._mark_paper_position_locked(p)
                for p in self._paper_positions.values()
                if p.account_id == account_id
            )

    def _max_pagination_pages(self) -> int:
        raw = self._options.get("max_pagination_pages", "5")
        try:
            return min(20, max(1, int(raw)))
        except ValueError:
            return 5

    def _fetch_paginated_order_rows(
        self, wire_acct: str, *, reason: str
    ) -> tuple[Mapping[str, Any], ...]:
        max_pages = self._max_pagination_pages()
        try:
            page_sz = max(1, int(self._options.get("orders_page_size", "25")))
        except ValueError:
            page_sz = 25
        collected: list[Mapping[str, Any]] = []
        seen_oids: set[str] = set()
        for page_num in range(1, max_pages + 1):
            p_arg: int | None = page_num if page_num > 1 else None
            resp = self._call_remote_read(
                reason,
                functools.partial(
                    self._feed.get_orders,
                    account_id=wire_acct,
                    include_tags=True,
                    page=p_arg,
                ),
            )
            payload = self._unwrap_remote_payload(resp, reason=reason)
            page_rows = extract_tradier_order_rows(payload)
            if not page_rows:
                break
            new_in_page = 0
            for r in page_rows:
                rid = str(r.get("id") or "").strip()
                if rid and rid in seen_oids:
                    continue
                if rid:
                    seen_oids.add(rid)
                collected.append(r)
                new_in_page += 1
            if len(page_rows) < page_sz or new_in_page == 0:
                break
        return tuple(collected)

    def _fetch_paginated_history_rows(
        self, wire_acct: str, *, cursor_ms: int
    ) -> tuple[Mapping[str, Any], ...]:
        max_pages = self._max_pagination_pages()
        has_custom_limit = "history_page_limit" in self._options
        try:
            page_sz = min(500, max(1, int(self._options.get("history_page_limit", "25"))))
        except ValueError:
            page_sz = 25
        collected: list[Mapping[str, Any]] = []
        seen_page_sigs: set[str] = set()
        for page_num in range(1, max_pages + 1):
            p_arg: int | None = page_num if page_num > 1 else None
            lim_arg: int | None = page_sz if (has_custom_limit or page_num > 1) else None
            resp = self._call_remote_read(
                "fills_unavailable",
                functools.partial(
                    self._feed.get_account_history,
                    account_id=wire_acct,
                    activity_type="trade,option",
                    page=p_arg,
                    limit=lim_arg,
                ),
            )
            payload = self._unwrap_remote_payload(resp, reason="fills_unavailable")
            raw_events = unwrap_tradier_items(payload, outer_key="history", inner_key="event")
            if not raw_events:
                break
            sig = hashlib.sha256(repr(raw_events).encode("utf-8")).hexdigest()
            if sig in seen_page_sigs:
                break
            seen_page_sigs.add(sig)
            page_trades = extract_tradier_history_trade_rows(payload)
            collected.extend(page_trades)
            if len(raw_events) < page_sz:
                break
            if cursor_ms >= 0:
                oldest_dt = parse_tradier_timestamp_utc(raw_events[-1].get("date"))
                if int(oldest_dt.timestamp() * 1000) < cursor_ms:
                    break
        return tuple(collected)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders")
            wire_acct = self._resolve_wire_account_id(account_id)
            rows = self._fetch_paginated_order_rows(wire_acct, reason="open_orders_unavailable")
            if not rows:
                return ()

            want_opt = self._market_type == "OPT"
            unit: QuantityUnit = "contracts" if want_opt else "shares"
            active: list[OrderSnapshot] = []
            for row in rows:
                opt_sym = clean_tradier_str(row.get("option_symbol"), upper=True) or ""
                und_sym = clean_tradier_str(row.get("symbol"), upper=True) or ""
                cls_str = clean_tradier_str(row.get("class"), lower=True) or ""
                is_opt_row = (
                    bool(opt_sym)
                    or cls_str in {"option", "multileg"}
                    or is_occ_option_symbol(und_sym)
                )
                if is_opt_row != want_opt:
                    continue
                target_sym = opt_sym or und_sym
                if not target_sym:
                    continue
                try:
                    canon = self.canonical_symbol(target_sym)
                except ContractError:
                    continue
                oid = clean_tradier_str(row.get("id")) or ""
                tag_str = clean_tradier_str(row.get("tag"))
                coid = self._direct_writer.lookup_client_order_id(
                    oid, tag=tag_str, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = project_tradier_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=oid,
                    client_order_id=coid,
                    strategy_id=strat,
                    fallback_quantity_unit=unit,
                )
                if oid:
                    self._direct_writer._record_tracked_order(
                        oid_str=oid,
                        coid_str=coid or oid,
                        tag_str=tag_str,
                        snap=snap,
                        strategy_id=strat,
                    )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_tradier_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills")
            wire_acct = self._resolve_wire_account_id(account_id)
            rows = self._fetch_paginated_history_rows(wire_acct, cursor_ms=cur_ms)
            if not rows:
                return (), cursor

            want_opt = self._market_type == "OPT"
            unit: QuantityUnit = "contracts" if want_opt else "shares"
            candidates: list[
                tuple[
                    int,
                    int,
                    str,
                    OrderSide,
                    Decimal,
                    Decimal,
                    Decimal,
                    Decimal,
                    datetime,
                    str,
                    str,
                    str,
                ]
            ] = []
            for rev_rank, row in enumerate(reversed(rows)):
                trade_sub = (
                    row.get("trade") if isinstance(row.get("trade"), Mapping) else row.get("option")
                )
                sub = trade_sub if isinstance(trade_sub, Mapping) else {}
                raw_sym = (
                    clean_tradier_str(sub.get("option_symbol"), upper=True)
                    or clean_tradier_str(sub.get("symbol"), upper=True)
                    or clean_tradier_str(row.get("symbol"), upper=True)
                    or ""
                )
                if not raw_sym or is_occ_option_symbol(raw_sym) != want_opt:
                    continue
                try:
                    canon = self.canonical_symbol(raw_sym)
                except ContractError:
                    continue
                raw_q_val = (
                    sub.get("quantity") if sub.get("quantity") is not None else row.get("quantity")
                )
                raw_qty = to_decimal(raw_q_val, "0")
                qty = abs(raw_qty)
                px_val = sub.get("price") if sub.get("price") is not None else row.get("price")
                px = to_decimal(px_val, "0")
                if qty <= Decimal("0") or px <= Decimal("0"):
                    continue
                comm_val = (
                    sub.get("commission")
                    if sub.get("commission") is not None
                    else row.get("commission")
                )
                comm = abs(to_decimal(comm_val, "0"))
                ts_utc = parse_tradier_timestamp_utc(row.get("date"))
                exec_ms = int(ts_utc.timestamp() * 1000)
                amt = to_decimal(row.get("amount"), "0")
                ttype = (
                    clean_tradier_str(sub.get("trade_type"))
                    or clean_tradier_str(row.get("type"))
                    or ""
                )
                desc = (
                    clean_tradier_str(sub.get("description"))
                    or clean_tradier_str(row.get("description"))
                    or ""
                )
                side = (
                    infer_tradier_history_trade_side(
                        raw_qty=raw_qty,
                        amount=amt,
                        trade_type=ttype,
                        description=desc,
                        has_sub=bool(sub),
                    )
                    or OrderSide.BUY
                )
                explicit_id = (
                    clean_tradier_str(row.get("id")) or clean_tradier_str(sub.get("id")) or ""
                )
                oid_raw = (
                    clean_tradier_str(row.get("order_id"))
                    or clean_tradier_str(sub.get("order_id"))
                    or ""
                )
                candidates.append(
                    (
                        exec_ms,
                        rev_rank,
                        canon,
                        side,
                        qty,
                        px,
                        comm,
                        amt,
                        ts_utc,
                        desc,
                        explicit_id,
                        oid_raw,
                    )
                )

            candidates.sort(key=lambda c: (c[0], c[1]))
            fp_counts: dict[str, int] = {}
            matching: list[tuple[int, FillSnapshot]] = []
            for (
                exec_ms,
                _rank,
                canon,
                side,
                qty,
                px,
                comm,
                amt,
                ts_utc,
                desc,
                explicit_id,
                oid_raw,
            ) in candidates:
                base_fp = f"{exec_ms}|{canon}|{side.value}|{qty}|{px}|{amt}|{oid_raw}"
                occ = fp_counts.get(base_fp, 0)
                fp_counts[base_fp] = occ + 1
                if explicit_id:
                    fid = explicit_id
                else:
                    digest = hashlib.sha256(
                        f"{base_fp}|{occ}".encode()
                    ).hexdigest()[:16]
                    fid = f"TRD-{exec_ms}-{digest}"
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                oid = oid_raw or fid
                coid = self._direct_writer.lookup_client_order_id(oid, account_id=account_id)
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit=unit,
                    fee=comm,
                    fee_currency="USD",
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "TRADIER",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "description": desc,
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: (it[0], it[1].fill_id))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: (it[0], it[1].fill_id))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order")
            wire_acct = self._resolve_wire_account_id(account_id)
            unit: QuantityUnit = "contracts" if self._market_type == "OPT" else "shares"
            resolved_oid = oid_clean or (
                self._direct_writer.lookup_venue_order_id(coid_clean, account_id=account_id)
                if coid_clean
                else None
            )

            if resolved_oid is not None:
                resp = self._call_remote_read(
                    "order_details_unavailable",
                    lambda: self._feed.query_order(
                        canon, resolved_oid, account_id=wire_acct, include_tags=True
                    ),
                )
                raw = resp.get_input_data()
                if isinstance(raw, Mapping) and is_tradier_payload_error(raw):
                    classified = classify_tradier_error(raw, binding=self._feed.credential_binding)
                    if classified is not None and classified.code == "ORDER_NOT_FOUND":
                        return None
                    self._unwrap_remote_payload(resp, reason="order_details_unavailable")
                payload = self._unwrap_remote_payload(resp, reason="order_details_unavailable")
                rows = extract_tradier_order_rows(payload)
                if not rows:
                    return None
                tag_str = clean_tradier_str(rows[0].get("tag"))
                coid = coid_clean or self._direct_writer.lookup_client_order_id(
                    resolved_oid, tag=tag_str, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(resolved_oid)
                snap = project_tradier_order_snapshot(
                    payload,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=resolved_oid,
                    client_order_id=coid,
                    strategy_id=strat,
                    fallback_quantity_unit=unit,
                )
                return snap if snap.symbol == canon else None

            # Fallback: scan `/accounts/{id}/orders?includeTags=true` across bounded pages
            for row in self._fetch_paginated_order_rows(
                wire_acct, reason="orders_list_unavailable"
            ):
                r_oid = clean_tradier_str(row.get("id")) or ""
                r_tag = clean_tradier_str(row.get("tag"))
                if coid_clean and r_tag == coid_clean:
                    snap = project_tradier_order_snapshot(
                        row,
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        codec=self._codec,
                        symbol_fallback=canon,
                        fallback_order_id=r_oid,
                        client_order_id=coid_clean,
                        fallback_quantity_unit=unit,
                    )
                    if snap.symbol == canon:
                        return snap
            return None

        with self._lock:
            oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    # ------------------------------------------------------------------
    # Tradier Options & Brokerage Domain Helpers
    # ------------------------------------------------------------------
    def get_option_chains(
        self,
        underlying: str,
        expiration: str,
        *,
        greeks: bool = True,
    ) -> tuple[TradierOptionContractData, ...]:
        """Fetch Tradier option chain + ORATS Greeks (`GET /markets/options/chains`)."""
        self._ensure_open()
        if not self.is_remote_backend:
            raise CapabilityNotSupportedError(
                "[TRADIER] Live/sandbox option chains require environment='sandbox' or 'live'"
            )
        self._require_remote_credentials("get_option_chains")
        resp = self._call_remote_read(
            "option_chains_unavailable",
            lambda: self._feed.get_option_chains(underlying, expiration, greeks=greeks),
        )
        payload = self._unwrap_remote_payload(resp, reason="option_chains_unavailable")
        if self._market_type == "OPT":
            self.load_instrument_specs(payload)
        return tuple(
            TradierOptionContractData(
                r,
                str(r.get("symbol") or ""),
                "OPT",
                has_been_json_encoded=True,
            ).init_data()
            for r in extract_tradier_option_chain_rows(payload)
        )

    def get_option_expirations(self, underlying: str) -> Mapping[str, Any]:
        """Fetch available option expiration dates (`GET /markets/options/expirations`)."""
        self._ensure_open()
        if not self.is_remote_backend:
            raise CapabilityNotSupportedError(
                "[TRADIER] Live/sandbox option expirations require environment='sandbox' or 'live'"
            )
        self._require_remote_credentials("get_option_expirations")
        resp = self._call_remote_read(
            "option_expirations_unavailable",
            lambda: self._feed.get_option_expirations(underlying),
        )
        return self._unwrap_remote_payload(resp, reason="option_expirations_unavailable")

    def get_option_strikes(self, underlying: str, expiration: str) -> Mapping[str, Any]:
        """Fetch available option strikes (`GET /markets/options/strikes`)."""
        self._ensure_open()
        if not self.is_remote_backend:
            raise CapabilityNotSupportedError(
                "[TRADIER] Live/sandbox option strikes require environment='sandbox' or 'live'"
            )
        self._require_remote_credentials("get_option_strikes")
        resp = self._call_remote_read(
            "option_strikes_unavailable",
            lambda: self._feed.get_option_strikes(underlying, expiration),
        )
        return self._unwrap_remote_payload(resp, reason="option_strikes_unavailable")

    def export_hot_state(self) -> dict[str, Any]:
        env_info = self._feed.get_environment_info()
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "market_type": self._market_type,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "rest_base_url": env_info["rest_base_url"],
                "streaming_supported": env_info["streaming_supported"],
                "rate_limit_per_min": env_info["rate_limit_per_min"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_tradier_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
    feed: TradierRequestData | None = None,
) -> TradierLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `TRADIER___STK` & `TRADIER___OPT`."""
    return TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
        feed=feed,
    )
