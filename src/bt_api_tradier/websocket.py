"""Official Tradier WebSocket & HTTP Streaming (`MarketStreamPort` & Account Event Stream).

Grounded in official Tradier Streaming documentation (`https://docs.tradier.com/brokerage-api/streaming`):
1. Market Data Streaming (Production Live Only):
   - Session endpoint: `POST https://api.tradier.com/v1/markets/events/session` ->
     `{"stream": {"url": "https://stream.tradier.com/v1/markets/events", "sessionid": "..."}}`
   - WebSocket endpoint: `wss://ws.tradier.com/v1/markets/events`
   - Subscription JSON:
     `{"symbols": ["AAPL", "SPY"], "sessionid": "<id>", "linebreak": true,
       "filter": ["trade", "quote", "summary", "timesale", "tradex"], "validOnly": true}`
   - Live symbol updates: resend updated JSON payload on the open WebSocket without reconnecting.
2. Account Event Streaming (Production Live Only, Beta):
   - Session endpoint: `POST https://api.tradier.com/v1/accounts/events/session` ->
     `{"stream": {"url": "...", "sessionid": "..."}}`
   - WebSocket endpoint: `wss://ws.tradier.com/v1/accounts/events`
   - Subscription JSON:
     `{"events": ["order"], "sessionid": "<id>", "excludeAccounts": [...]}`
   - Periodic `heartbeat` events keep the stream healthy; `order` events are ingested as
     non-coalesceable (`coalesceable=False`) `OrderSnapshot` envelopes.
3. Official Sandbox Streaming Rule (`https://docs.tradier.com/brokerage-api/overview/faq`):
   "Can I access streaming in the paper trading environment? Presently, we do not offer a delayed
   streaming endpoint for paper trading."
   Both `TradierMarketStream` and `TradierAccountStream` fail closed with
   `CapabilityNotSupportedError` when `environment != 'live'`.
"""

from __future__ import annotations

import contextlib
import json
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Self

from bt_api_base.adapter.streaming import UnifiedWsStream
from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    MalformedPayloadError,
)
from bt_api_base.contracts.models import (
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.ports import MarketStreamPort

from bt_api_tradier.containers.tickers import TradierTickerData
from bt_api_tradier.environment import (
    LIVE_ACCOUNT_WS_URL,
    LIVE_MARKET_WS_URL,
    LIVE_STREAM_HTTP_BASE_URL,
    TradierEnvironment,
    parse_tradier_environment,
)
from bt_api_tradier.feeds.request_base import TradierRequestData
from bt_api_tradier.normalization import (
    clean_tradier_str,
    parse_tradier_timestamp_utc,
    to_decimal,
)
from bt_api_tradier.symbol_codec import TradierSymbolCodec, is_occ_option_symbol

_VALID_MARKET_FILTERS: frozenset[str] = frozenset(
    {"trade", "quote", "summary", "timesale", "tradex"}
)

_WS_ORDER_STATUS_MAP: dict[str, OrderLifecycleStatus] = {
    "ok": OrderLifecycleStatus.SUBMITTED,
    "pending": OrderLifecycleStatus.SUBMITTED,
    "calculated": OrderLifecycleStatus.SUBMITTED,
    "accepted_for_bidding": OrderLifecycleStatus.SUBMITTED,
    "open": OrderLifecycleStatus.OPEN,
    "held": OrderLifecycleStatus.OPEN,
    "partially_filled": OrderLifecycleStatus.PARTIALLY_FILLED,
    "partial": OrderLifecycleStatus.PARTIALLY_FILLED,
    "filled": OrderLifecycleStatus.FILLED,
    "canceled": OrderLifecycleStatus.CANCELED,
    "cancelled": OrderLifecycleStatus.CANCELED,
    "expired": OrderLifecycleStatus.EXPIRED,
    "rejected": OrderLifecycleStatus.REJECTED,
    "error": OrderLifecycleStatus.REJECTED,
}

MAX_WS_FRAME_BYTES = 4 * 1024 * 1024

__all__ = [
    "MAX_WS_FRAME_BYTES",
    "TradierAccountStream",
    "TradierMarketStream",
    "build_account_ws_subscription_payload",
    "build_http_market_stream_params",
    "build_market_ws_subscription_payload",
    "extract_tradier_stream_session_id",
    "split_newline_json_frames",
]


def extract_tradier_stream_session_id(payload: Any) -> tuple[str, str]:
    """Extract `(session_id, stream_url)` from `POST /{markets|accounts}/events/session` JSON."""
    if not isinstance(payload, Mapping):
        raise MalformedPayloadError("[TRADIER] Stream session response must be a JSON object")
    stream_obj = payload.get("stream")
    if not isinstance(stream_obj, Mapping):
        raise MalformedPayloadError("[TRADIER] Stream session response missing 'stream' object")
    session_id = str(stream_obj.get("sessionid") or "").strip()
    url = str(stream_obj.get("url") or f"{LIVE_STREAM_HTTP_BASE_URL}/markets/events").strip()
    if not session_id:
        raise MalformedPayloadError("[TRADIER] Stream session response missing 'sessionid'")
    return session_id, url


def build_market_ws_subscription_payload(
    *,
    session_id: str,
    symbols: Sequence[str],
    filters: Sequence[str] = ("trade", "quote", "summary"),
    linebreak: bool = True,
    valid_only: bool = True,
    advanced_details: bool = False,
) -> dict[str, Any]:
    """Build official `wss://ws.tradier.com/v1/markets/events` subscription JSON dict."""
    sid = str(session_id or "").strip()
    if not sid:
        raise ContractError("[TRADIER] Market WebSocket subscription requires non-empty session_id")
    norm_syms = [str(s).strip().upper() for s in symbols if str(s).strip()]
    if not norm_syms:
        raise ContractError("[TRADIER] Market WebSocket subscription requires at least one symbol")
    norm_filters: list[str] = []
    for f in filters:
        fl = str(f).strip().lower()
        if fl not in _VALID_MARKET_FILTERS:
            raise ContractError(
                f"[TRADIER] Unsupported market stream filter {f!r}; "
                f"expected subset of {sorted(_VALID_MARKET_FILTERS)}"
            )
        if fl not in norm_filters:
            norm_filters.append(fl)

    payload: dict[str, Any] = {
        "symbols": norm_syms,
        "sessionid": sid,
        "linebreak": bool(linebreak),
        "validOnly": bool(valid_only),
    }
    if norm_filters:
        payload["filter"] = norm_filters
    if advanced_details:
        payload["advancedDetails"] = True
    return payload


def build_http_market_stream_params(
    *,
    session_id: str,
    symbols: Sequence[str],
    filters: Sequence[str] = ("trade", "quote", "summary"),
    linebreak: bool = True,
    valid_only: bool = True,
) -> dict[str, str]:
    """Build form/query params for `https://stream.tradier.com/v1/markets/events` HTTP streaming."""
    ws_payload = build_market_ws_subscription_payload(
        session_id=session_id,
        symbols=symbols,
        filters=filters,
        linebreak=linebreak,
        valid_only=valid_only,
    )
    out: dict[str, str] = {
        "sessionid": str(ws_payload["sessionid"]),
        "symbols": ",".join(ws_payload["symbols"]),
        "linebreak": "true" if ws_payload["linebreak"] else "false",
        "validOnly": "true" if ws_payload["validOnly"] else "false",
    }
    if "filter" in ws_payload:
        out["filter"] = ",".join(ws_payload["filter"])
    return out


def build_account_ws_subscription_payload(
    *,
    session_id: str,
    events: Sequence[str] = ("order",),
    exclude_accounts: Sequence[str] = (),
) -> dict[str, Any]:
    """Build official `wss://ws.tradier.com/v1/accounts/events` subscription JSON dict."""
    sid = str(session_id or "").strip()
    if not sid:
        raise ContractError(
            "[TRADIER] Account WebSocket subscription requires non-empty session_id"
        )
    ev_list = [str(e).strip().lower() for e in events if str(e).strip()]
    if not ev_list:
        ev_list = ["order"]
    payload: dict[str, Any] = {
        "events": ev_list,
        "sessionid": sid,
    }
    excluded = [str(a).strip() for a in exclude_accounts if str(a).strip()]
    if excluded:
        payload["excludeAccounts"] = excluded
    return payload


def split_newline_json_frames(
    raw_frame: str | bytes,
    *,
    max_frame_bytes: int = MAX_WS_FRAME_BYTES,
) -> tuple[Mapping[str, Any], ...]:
    """Decode single or newline-separated (`linebreak=true`) Tradier JSON stream frames."""
    if isinstance(raw_frame, bytes):
        if len(raw_frame) > max_frame_bytes:
            raise MalformedPayloadError(
                f"[TRADIER] Stream frame size {len(raw_frame)} exceeds {max_frame_bytes} bytes"
            )
        try:
            text = raw_frame.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise MalformedPayloadError(
                f"[TRADIER] Invalid UTF-8 bytes on Tradier stream: {exc}"
            ) from exc
    else:
        text = str(raw_frame)
        if len(text.encode("utf-8")) > max_frame_bytes:
            raise MalformedPayloadError(
                f"[TRADIER] Stream frame exceeds {max_frame_bytes} bytes"
            )
    stripped = text.strip()
    if not stripped:
        return ()
    out: list[Mapping[str, Any]] = []
    for line in stripped.splitlines():
        chunk = line.strip()
        if not chunk:
            continue
        try:
            parsed = json.loads(chunk)
        except json.JSONDecodeError as exc:
            raise MalformedPayloadError(
                f"[TRADIER] Malformed JSON frame on Tradier stream: {exc}"
            ) from exc
        if isinstance(parsed, Mapping):
            out.append(parsed)
    return tuple(out)


class TradierMarketStream(MarketStreamPort):
    """Production `MarketStreamPort` for Tradier (`wss://ws.tradier.com/v1/markets/events`)."""

    def __init__(
        self,
        *,
        route: str = "TRADIER___STK",
        environment: str = "live",
        feed: TradierRequestData | None = None,
        session_id: str | None = None,
        ws_url: str = LIVE_MARKET_WS_URL,
        filters: Sequence[str] = ("trade", "quote", "summary"),
        heartbeat_timeout_sec: float = 30.0,
        ws_connector: Callable[[str], Any] | None = None,
        spawn_reader: bool = False,
    ) -> None:
        self.route = str(route or "TRADIER___STK").strip().upper()
        self._market_type = "OPT" if self.route.endswith("___OPT") else "STK"
        self._codec = TradierSymbolCodec(self._market_type)
        self._feed = feed
        resolved_env: TradierEnvironment = (
            feed.environment if feed is not None else parse_tradier_environment(environment)
        )
        self._environment: TradierEnvironment = resolved_env
        self._ws_url = ws_url
        self._filters = tuple(filters)
        self._session_id: str | None = session_id.strip() if session_id else None
        self._ws_connector = ws_connector
        self._spawn_reader = bool(spawn_reader)
        self._ws_conn: Any = None
        self._ws_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._state_lock = threading.RLock()
        self._symbols: list[str] = []
        self._last_state_by_symbol: dict[str, dict[str, Decimal | None]] = {}
        self._event_counter = 0
        self._engine = UnifiedWsStream(
            route=self.route,
            account_id="public",
            heartbeat_timeout_sec=heartbeat_timeout_sec,
        )

    @property
    def environment(self) -> TradierEnvironment:
        return self._environment

    @property
    def session_id(self) -> str | None:
        return self._session_id

    @property
    def stream_epoch(self) -> str:
        return self._engine.stream_epoch

    @property
    def is_healthy(self) -> bool:
        return self._engine.is_healthy

    @property
    def recovery_required(self) -> bool:
        with self._engine._lock:
            return bool(self._engine._recovery_required)

    def mark_reconciled(self) -> None:
        """Clear post-reconnect `recovery_required` flag once snapshot reconciliation completes."""
        with self._engine._lock:
            self._engine._recovery_required = False
            self._engine._last_rx_mono = time.monotonic()

    def _require_live_streaming(self) -> None:
        if self._environment != "live":
            raise CapabilityNotSupportedError(
                f"[{self.route}] Tradier streaming is not available in "
                f"environment={self._environment!r}; official Tradier FAQ confirms paper/sandbox "
                "does not offer a streaming endpoint."
            )

    def ensure_session(self, *, force_new: bool = False) -> str:
        """Obtain or reuse short-lived Tradier market streaming `sessionid`."""
        self._require_live_streaming()
        with self._state_lock:
            if self._session_id and not force_new:
                return self._session_id
            if self._feed is None:
                raise ContractError(
                    f"[{self.route}] TradierMarketStream requires a live TradierRequestData feed "
                    "or explicit session_id to start streaming"
                )
            resp = self._feed.create_market_stream_session()
            sid, _url = extract_tradier_stream_session_id(resp.get_input_data())
            self._session_id = sid
            return sid

    def _reader_loop(self, conn: Any) -> None:
        while not self._stop_event.is_set():
            try:
                raw = conn.recv()
            except Exception:
                if not self._stop_event.is_set():
                    self.trigger_reconnect(reason="reader_disconnect", rotate_session=True)
                return
            if raw is None or raw in ("", b""):
                if not self._stop_event.is_set():
                    self.trigger_reconnect(reason="reader_eof", rotate_session=True)
                return
            with contextlib.suppress(MalformedPayloadError):
                self.ingest_raw_frame(raw)

    def start(self) -> None:
        self._require_live_streaming()
        with self._state_lock:
            self._stop_event.clear()
            if self._feed is not None or self._session_id is not None:
                self.ensure_session(force_new=False)
            self._engine.start()
            if self._ws_connector is not None and self._ws_conn is None:
                self._ws_conn = self._ws_connector(self._ws_url)
                if self._symbols and self._session_id:
                    self._send_subscription_locked()
            conn = self._ws_conn
            if (
                self._spawn_reader
                and conn is not None
                and callable(getattr(conn, "recv", None))
                and (self._ws_thread is None or not self._ws_thread.is_alive())
            ):
                t = threading.Thread(
                    target=self._reader_loop,
                    args=(conn,),
                    name=f"tradier-mkt-ws-{self.route}",
                    daemon=True,
                )
                self._ws_thread = t
                t.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._state_lock:
            conn = self._ws_conn
            self._ws_conn = None
            thread = self._ws_thread
            self._ws_thread = None
            self._last_state_by_symbol.clear()
            self._engine.stop()
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
        if (
            thread is not None
            and thread.is_alive()
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=2.0)

    def close(self) -> None:
        self.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.stop()

    def _send_subscription_locked(self) -> dict[str, Any]:
        if not self._session_id:
            self.ensure_session(force_new=False)
        assert self._session_id is not None
        payload = build_market_ws_subscription_payload(
            session_id=self._session_id,
            symbols=self._symbols,
            filters=self._filters,
        )
        if self._ws_conn is not None:
            self._ws_conn.send(json.dumps(payload, separators=(",", ":")))
        for sym in self._symbols:
            self._engine.record_subscription_ack(sym)
        return payload

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        self._require_live_streaming()
        with self._state_lock:
            normalized_topics: list[str] = []
            for topic in topics:
                raw = str(topic or "").strip()
                if not raw:
                    continue
                sym_part = raw.split(":", 1)[-1] if ":" in raw else raw
                canon = self._codec.to_canonical_symbol(sym_part)
                if canon not in self._symbols:
                    self._symbols.append(canon)
                normalized_topics.append(canon)
            tracked = self._engine.subscribe(normalized_topics, ack_timeout_sec=ack_timeout_sec)
            if self._symbols and (self._session_id is not None or self._feed is not None):
                self._send_subscription_locked()
            return tracked

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        """Remove subscribed symbols and resend live subscription list when symbols remain."""
        self._require_live_streaming()
        removed: list[str] = []
        with self._state_lock:
            for topic in topics:
                raw = str(topic or "").strip()
                if not raw:
                    continue
                sym_part = raw.split(":", 1)[-1] if ":" in raw else raw
                canon = self._codec.to_canonical_symbol(sym_part)
                if canon in self._symbols:
                    self._symbols.remove(canon)
                    self._last_state_by_symbol.pop(canon, None)
                    removed.append(canon)
            if (
                removed
                and self._symbols
                and self._ws_conn is not None
                and (self._session_id is not None or self._feed is not None)
            ):
                self._send_subscription_locked()
        return tuple(removed)

    def ingest_raw_frame(self, raw_frame: str | bytes) -> tuple[StreamEventEnvelope, ...]:
        """Decode single/newline-delimited Tradier Market WS frames into `StreamEventEnvelope`s."""
        self._require_live_streaming()
        frames = split_newline_json_frames(raw_frame)
        emitted: list[StreamEventEnvelope] = []
        for msg in frames:
            ev_type = str(msg.get("type") or "quote").strip().lower()
            if ev_type == "timesale" and bool(msg.get("cancel")) is True:
                continue
            raw_sym = clean_tradier_str(msg.get("symbol"), upper=True) or ""
            if not raw_sym:
                continue
            try:
                canon = self._codec.to_canonical_symbol(raw_sym)
            except ContractError:
                continue

            tk_container = TradierTickerData(
                msg,
                canon,
                self._market_type,
                has_been_json_encoded=True,
            )
            decs = tk_container.extract_decimals_usd()
            ts_utc = parse_tradier_timestamp_utc(
                msg.get("date") or msg.get("biddate") or msg.get("askdate") or msg.get("timestamp")
            )

            with self._state_lock:
                state = self._last_state_by_symbol.setdefault(
                    canon,
                    {
                        "last_price": None,
                        "bid_price": None,
                        "ask_price": None,
                        "bid_size": None,
                        "ask_size": None,
                    },
                )
                for key in ("last_price", "bid_price", "ask_price", "bid_size", "ask_size"):
                    if decs.get(key) is not None:
                        state[key] = decs[key]
                self._event_counter += 1
                seq_num = self._event_counter
                snap = TickerSnapshot(
                    route=self.route,
                    symbol=canon,
                    last_price=state["last_price"],
                    bid_price=state["bid_price"],
                    ask_price=state["ask_price"],
                    bid_size=state["bid_size"],
                    ask_size=state["ask_size"],
                    observed_at_utc=ts_utc,
                )
                emitted.append(
                    self._engine.ingest_event(
                        snap,
                        dedup_key=f"{self.stream_epoch}:mkt:{ev_type}:{canon}:{seq_num}",
                        coalesceable=True,
                    )
                )
                if ev_type == "quote" and (
                    state["bid_price"] is not None or state["ask_price"] is not None
                ):
                    bids = (
                        ((state["bid_price"], state["bid_size"] or Decimal("0")),)
                        if state["bid_price"] is not None
                        and state["bid_price"] > Decimal("0")
                        and (state["bid_size"] or Decimal("0")) > Decimal("0")
                        else ()
                    )
                    asks = (
                        ((state["ask_price"], state["ask_size"] or Decimal("0")),)
                        if state["ask_price"] is not None
                        and state["ask_price"] > Decimal("0")
                        and (state["ask_size"] or Decimal("0")) > Decimal("0")
                        else ()
                    )
                    book = OrderBookSnapshot(
                        route=self.route,
                        symbol=canon,
                        bids=bids,
                        asks=asks,
                        sequence=seq_num,
                        observed_at_utc=ts_utc,
                    )
                    emitted.append(
                        self._engine.ingest_event(
                            book,
                            dedup_key=f"{self.stream_epoch}:book:{canon}:{seq_num}",
                            coalesceable=True,
                        )
                    )
        return tuple(emitted)

    def trigger_reconnect(
        self, *, reason: str = "disconnect", rotate_session: bool = False
    ) -> bool:
        with self._state_lock:
            self._last_state_by_symbol.clear()
            if rotate_session:
                self._session_id = None
        return self._engine.trigger_single_flight_reconnect(reason=reason)

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        return self._engine.poll_events(after_sequence=after_sequence, limit=limit)

    def ack_events(self, sequence: int, *, expected_epoch: str) -> int:
        return self._engine.ack_up_to(sequence, expected_epoch=expected_epoch)


class TradierAccountStream:
    """Production Account Event WebSocket Stream (`wss://ws.tradier.com/v1/accounts/events`)."""

    def __init__(
        self,
        *,
        route: str = "TRADIER___STK",
        account_id: str,
        environment: str = "live",
        feed: TradierRequestData | None = None,
        session_id: str | None = None,
        ws_url: str = LIVE_ACCOUNT_WS_URL,
        exclude_accounts: Sequence[str] = (),
        heartbeat_timeout_sec: float = 45.0,
        ws_connector: Callable[[str], Any] | None = None,
        spawn_reader: bool = False,
    ) -> None:
        self.route = str(route or "TRADIER___STK").strip().upper()
        self.account_id = str(account_id or "").strip()
        if not self.account_id:
            raise ContractError("[TRADIER] TradierAccountStream requires non-empty account_id")
        self._market_type = "OPT" if self.route.endswith("___OPT") else "STK"
        self._stk_codec = TradierSymbolCodec("STK")
        self._opt_codec = TradierSymbolCodec("OPT")
        self._feed = feed
        self._environment: TradierEnvironment = (
            feed.environment if feed is not None else parse_tradier_environment(environment)
        )
        self._ws_url = ws_url
        self._exclude_accounts = tuple(exclude_accounts)
        self._session_id: str | None = session_id.strip() if session_id else None
        self._ws_connector = ws_connector
        self._spawn_reader = bool(spawn_reader)
        self._ws_conn: Any = None
        self._ws_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._lock = threading.RLock()
        self._heartbeat_count = 0
        self._event_counter = 0
        self._engine = UnifiedWsStream(
            route=self.route,
            account_id=self.account_id,
            heartbeat_timeout_sec=heartbeat_timeout_sec,
        )

    @property
    def session_id(self) -> str | None:
        return self._session_id

    @property
    def heartbeat_count(self) -> int:
        return self._heartbeat_count

    @property
    def stream_epoch(self) -> str:
        return self._engine.stream_epoch

    @property
    def is_healthy(self) -> bool:
        return self._engine.is_healthy

    @property
    def recovery_required(self) -> bool:
        with self._engine._lock:
            return bool(self._engine._recovery_required)

    def mark_reconciled(self) -> None:
        """Clear post-reconnect `recovery_required` flag once account reconciliation completes."""
        with self._engine._lock:
            self._engine._recovery_required = False
            self._engine._last_rx_mono = time.monotonic()

    def _require_live_streaming(self) -> None:
        if self._environment != "live":
            raise CapabilityNotSupportedError(
                f"[{self.route}] Tradier account event streaming is not available in "
                f"environment={self._environment!r}; paper/sandbox does not offer streaming."
            )

    def ensure_session(self, *, force_new: bool = False) -> str:
        self._require_live_streaming()
        with self._lock:
            if self._session_id and not force_new:
                return self._session_id
            if self._feed is None:
                raise ContractError(
                    f"[{self.route}] TradierAccountStream requires a live TradierRequestData feed "
                    "or explicit session_id"
                )
            resp = self._feed.create_account_stream_session()
            sid, _url = extract_tradier_stream_session_id(resp.get_input_data())
            self._session_id = sid
            return sid

    def _reader_loop(self, conn: Any) -> None:
        while not self._stop_event.is_set():
            try:
                raw = conn.recv()
            except Exception:
                if not self._stop_event.is_set():
                    self.trigger_reconnect(reason="reader_disconnect", rotate_session=True)
                return
            if raw is None or raw in ("", b""):
                if not self._stop_event.is_set():
                    self.trigger_reconnect(reason="reader_eof", rotate_session=True)
                return
            with contextlib.suppress(MalformedPayloadError):
                self.ingest_raw_frame(raw)

    def start(self) -> None:
        self._require_live_streaming()
        with self._lock:
            self._stop_event.clear()
            sid = self.ensure_session(force_new=False)
            self._engine.start()
            if self._ws_connector is not None and self._ws_conn is None:
                self._ws_conn = self._ws_connector(self._ws_url)
                sub = build_account_ws_subscription_payload(
                    session_id=sid,
                    events=("order",),
                    exclude_accounts=self._exclude_accounts,
                )
                self._ws_conn.send(json.dumps(sub, separators=(",", ":")))
            self._engine.record_subscription_ack("order")
            conn = self._ws_conn
            if (
                self._spawn_reader
                and conn is not None
                and callable(getattr(conn, "recv", None))
                and (self._ws_thread is None or not self._ws_thread.is_alive())
            ):
                t = threading.Thread(
                    target=self._reader_loop,
                    args=(conn,),
                    name=f"tradier-acct-ws-{self.account_id}",
                    daemon=True,
                )
                self._ws_thread = t
                t.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            conn = self._ws_conn
            self._ws_conn = None
            thread = self._ws_thread
            self._ws_thread = None
            self._engine.stop()
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
        if (
            thread is not None
            and thread.is_alive()
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=2.0)

    def close(self) -> None:
        self.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.stop()

    def trigger_reconnect(
        self, *, reason: str = "disconnect", rotate_session: bool = False
    ) -> bool:
        with self._lock:
            if rotate_session:
                self._session_id = None
        return self._engine.trigger_single_flight_reconnect(reason=reason)

    def ingest_raw_frame(
        self,
        raw_frame: str | bytes,
        *,
        session_generation: int = 1,
    ) -> tuple[StreamEventEnvelope, ...]:
        """Ingest Account WS `heartbeat` or `order` JSON frames (private events never coalesce)."""
        self._require_live_streaming()
        if (
            isinstance(session_generation, bool)
            or not isinstance(session_generation, int)
            or session_generation < 1
        ):
            raise ContractError("[TRADIER] session_generation must be an integer >= 1")
        frames = split_newline_json_frames(raw_frame)
        emitted: list[StreamEventEnvelope] = []
        for msg in frames:
            ev_kind = str(msg.get("event") or msg.get("type") or "").strip().lower()
            if ev_kind == "heartbeat":
                with self._lock:
                    self._heartbeat_count += 1
                    self._engine.record_subscription_ack("heartbeat")
                continue

            acct = (
                clean_tradier_str(msg.get("account"))
                or clean_tradier_str(msg.get("account_id"))
                or self.account_id
            )
            if acct in self._exclude_accounts:
                continue

            oid = (
                clean_tradier_str(msg.get("id"))
                or clean_tradier_str(msg.get("order_id"))
                or ""
            )
            if not oid:
                continue
            sym = (
                clean_tradier_str(msg.get("option_symbol"), upper=True)
                or clean_tradier_str(msg.get("symbol"), upper=True)
                or ""
            )
            if not sym:
                continue
            is_opt = is_occ_option_symbol(sym)
            try:
                canon_sym = (
                    self._opt_codec.to_canonical_symbol(sym)
                    if is_opt
                    else self._stk_codec.to_canonical_symbol(sym)
                )
            except ContractError:
                continue
            eff_route = "TRADIER___OPT" if is_opt else "TRADIER___STK"
            q_unit: QuantityUnit = "contracts" if is_opt else "shares"

            raw_side = clean_tradier_str(msg.get("side"), lower=True) or "buy"
            side = OrderSide.SELL if raw_side.startswith("sell") else OrderSide.BUY
            raw_type = (
                clean_tradier_str(msg.get("order_type"), lower=True)
                or clean_tradier_str(msg.get("type"), lower=True)
                or "limit"
            )
            if raw_type == "market":
                otype = OrderType.MARKET
            elif raw_type == "stop":
                otype = OrderType.STOP_MARKET
            elif raw_type == "stop_limit":
                otype = OrderType.STOP_LIMIT
            else:
                otype = OrderType.LIMIT

            raw_st = clean_tradier_str(msg.get("status"), lower=True) or "open"
            status = _WS_ORDER_STATUS_MAP.get(raw_st, OrderLifecycleStatus.OPEN)
            qty = to_decimal(msg.get("quantity"), "0")
            filled = to_decimal(msg.get("exec_quantity"), "0")
            px_dec = to_decimal(msg.get("price"), "0")
            avg_dec = to_decimal(msg.get("avg_fill_price"), "0")
            coid = clean_tradier_str(msg.get("tag")) or clean_tradier_str(msg.get("partner_id"))
            ts_cand = clean_tradier_str(msg.get("transaction_date")) or clean_tradier_str(
                msg.get("create_date")
            )
            ts_utc = (
                parse_tradier_timestamp_utc(ts_cand) if ts_cand is not None else datetime.now(UTC)
            )
            effect = (
                PositionEffect.CLOSE
                if raw_side in {"buy_to_close", "sell_to_close", "buy_to_cover"}
                else (
                    PositionEffect.OPEN
                    if raw_side in {"buy_to_open", "sell_to_open", "sell_short"}
                    else PositionEffect.AUTO
                )
            )
            order_snap = OrderSnapshot(
                route=eff_route,
                account_id=acct,
                symbol=canon_sym,
                order_id=oid,
                client_order_id=coid,
                side=side,
                order_type=otype,
                status=status,
                quantity=max(qty, filled),
                filled_quantity=filled,
                quantity_unit=q_unit,
                price=px_dec if px_dec > Decimal("0") else None,
                avg_fill_price=avg_dec if avg_dec > Decimal("0") else None,
                position_effect=effect,
                updated_at_utc=ts_utc,
                venue_extensions={
                    "exchange": "TRADIER",
                    "native_side": raw_side,
                    "raw_status": raw_st,
                },
            )
            with self._lock:
                self._event_counter += 1
                dedup = (
                    f"{self.stream_epoch}:acct_order:{oid}:{raw_st}:{filled}:{self._event_counter}"
                )
                emitted.append(
                    self._engine.ingest_event(
                        order_snap,
                        dedup_key=dedup,
                        coalesceable=False,
                        session_generation=session_generation,
                    )
                )
        return tuple(emitted)

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        return self._engine.poll_events(after_sequence=after_sequence, limit=limit)

    def ack_events(self, sequence: int, *, expected_epoch: str) -> int:
        return self._engine.ack_up_to(sequence, expected_epoch=expected_epoch)
