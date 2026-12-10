"""Concrete L0 typed ports for Tradier (`TRADIER___STK` & `TRADIER___OPT`).

Implements 7 neutral L0 provider ports from `bt_api_base.contracts.ports`:
1. `TradierSymbolCodec` (`SymbolCodecPort` — US Equities/ETFs `STK` & compact OCC Options `OPT`)
2. `TradierMarketStream` (`MarketStreamPort` — official Market WebSocket `wss://ws.tradier.com/v1/markets/events`,
   live-only; fails closed in sandbox/paper per official FAQ)
3. `TradierAccountSessionAdapter` (`AccountSessionPort` — verifies via `GET /user/profile` and
   supports Partner OAuth 2.0 refresh via `POST /oauth/refreshtoken`)
4. `TradierMarketSessionAdapter` (`MarketSessionProviderPort` — stream health or `/markets/clock`)
5. `TradierExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies remote
   brokerage `account_number` in `GET /user/profile` and strict `sandbox` vs `live` separation)
6. `TradierOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
   `/accounts/{id}/orders` + `/accounts/{id}/positions` cuts, handling Tradier `"null"` empty sets)
7. `TradierTradingCalendarAdapter` (`TradingCalendarPort` — backed by `GET /markets/calendar` with
   `America/New_York` trading day resolution)
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    TradingCalendarPort,
)

from bt_api_tradier.containers import extract_tradier_profile_accounts, unwrap_tradier_items
from bt_api_tradier.environment import parse_tradier_environment
from bt_api_tradier.errors import is_tradier_payload_error
from bt_api_tradier.feeds.request_base import TradierRequestData
from bt_api_tradier.symbol_codec import TradierSymbolCodec
from bt_api_tradier.websocket import TradierAccountStream, TradierMarketStream

_NY_TZ = ZoneInfo("America/New_York")

__all__ = [
    "TradierAccountSessionAdapter",
    "TradierAccountStream",
    "TradierExecutionIdentityAssuranceAdapter",
    "TradierMarketSessionAdapter",
    "TradierMarketStream",
    "TradierOrderPositionEvidenceAdapter",
    "TradierSymbolCodec",
    "TradierTradingCalendarAdapter",
    "create_tradier_account_session_port",
    "create_tradier_account_stream_port",
    "create_tradier_identity_assurance_port",
    "create_tradier_market_session_port",
    "create_tradier_opt_market_stream_port",
    "create_tradier_opt_symbol_codec",
    "create_tradier_order_position_evidence_port",
    "create_tradier_stk_market_stream_port",
    "create_tradier_stk_symbol_codec",
    "create_tradier_trading_calendar_port",
]


class TradierAccountSessionAdapter(AccountSessionPort):
    """Thread-safe account session port verified via `GET /v1/user/profile`."""

    def __init__(
        self,
        feed: TradierRequestData,
        *,
        on_generation_bump: Callable[[], int | None] | None = None,
    ) -> None:
        self._feed = feed
        self._lock = threading.RLock()
        self._generation = 1
        self._verified_ok = False
        self._on_generation_bump = on_generation_bump

    def _advance_generation_locked(self) -> int:
        if self._on_generation_bump is not None:
            synced = self._on_generation_bump()
            if isinstance(synced, int) and synced > self._generation:
                self._generation = synced
                return self._generation
        self._generation += 1
        return self._generation

    def bump_generation(self) -> int:
        with self._lock:
            gen = self._advance_generation_locked()
            self._verified_ok = False
            return gen

    def session_generation(self) -> int:
        with self._lock:
            return self._generation

    def refresh_and_bump(self, *, refresh_token: str | None = None) -> bool:
        """Refresh Partner OAuth `access_token` (`POST /oauth/refreshtoken`) & bump generation."""
        with self._lock:
            if self._feed.is_closed:
                self._verified_ok = False
                return False
            try:
                resp = self._feed.refresh_oauth_access_token(refresh_token=refresh_token)
                raw = resp.get_input_data()
                ok = (
                    isinstance(raw, Mapping)
                    and not is_tradier_payload_error(raw)
                    and bool(raw.get("access_token"))
                )
                if ok:
                    self._advance_generation_locked()
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def verify_once(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                self._verified_ok = False
                return False
            try:
                resp = self._feed.get_user_profile()
                raw = resp.get_input_data()
                ok = (
                    isinstance(raw, Mapping)
                    and not is_tradier_payload_error(raw)
                    and isinstance(raw.get("profile"), Mapping)
                )
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def is_ready(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                return False
            return self._verified_ok


class TradierMarketSessionAdapter(MarketSessionProviderPort):
    """Market session readiness port checking WS stream health or REST `/markets/clock`."""

    def __init__(
        self,
        feed: TradierRequestData,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def is_market_ready(self) -> bool:
        if self._feed.is_closed:
            return False
        if self._stream is not None and self._stream.is_healthy:
            return True
        if not self._feed.is_connected() or not self._feed.has_credentials():
            return False
        try:
            raw = self._feed.get_market_clock().get_input_data()
            return (
                isinstance(raw, Mapping)
                and not is_tradier_payload_error(raw)
                and isinstance(raw.get("clock"), Mapping)
            )
        except Exception:
            return False


class TradierExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verifies environment (`live` vs `sandbox`) and `account_number` in `GET /user/profile`.

    Prevents accidental routing of a sandbox paper `account_id` against `live` or vice versa!
    """

    def __init__(
        self,
        feed: TradierRequestData,
        account_id: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = (account_id or feed.account_id).strip()

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        want_acct = expected_account_id.strip()
        if self._feed.is_closed or not want_acct:
            return False
        if self._account_id and want_acct != self._account_id:
            return False
        try:
            norm_env = parse_tradier_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        # Cross-verify REST host matches environment strictly
        rest_url = str(env_info.get("rest_base_url") or "")
        if norm_env == "live" and "sandbox.tradier.com" in rest_url:
            return False
        if norm_env != "live" and "api.tradier.com" in rest_url:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            raw = self._feed.get_user_profile().get_input_data()
            if not isinstance(raw, Mapping) or is_tradier_payload_error(raw):
                return False
            accounts = extract_tradier_profile_accounts(raw)
            if not accounts:
                return False
            return any(
                str(acct.get("account_number") or "").strip() == want_acct for acct in accounts
            )
        except Exception:
            return False


class TradierOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verifies authoritative open-order (`/orders`) and position (`/positions`) cuts.

    Honors Tradier's empty-collection JSON quirk (`{"orders": "null"}`, `{"positions": "null"}`).
    """

    def __init__(
        self,
        feed: TradierRequestData,
        account_id: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = (account_id or feed.account_id).strip()

    def has_authoritative_cut(self, account_id: str) -> bool:
        want_acct = account_id.strip()
        if self._feed.is_closed or not want_acct:
            return False
        if self._account_id and want_acct != self._account_id:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            ord_raw = self._feed.get_orders(account_id=want_acct).get_input_data()
            pos_raw = self._feed.get_positions(account_id=want_acct).get_input_data()
            if not isinstance(ord_raw, Mapping) or not isinstance(pos_raw, Mapping):
                return False
            if is_tradier_payload_error(ord_raw) or is_tradier_payload_error(pos_raw):
                return False
            return "orders" in ord_raw and "positions" in pos_raw
        except Exception:
            return False


class TradierTradingCalendarAdapter(TradingCalendarPort):
    """Thread-safe US Equity & Options trading calendar port (`GET /v1/markets/calendar`)."""

    def __init__(
        self,
        feed: TradierRequestData,
        *,
        max_cached_months: int = 64,
    ) -> None:
        self._feed = feed
        self._lock = threading.RLock()
        self._max_cached_months = max(4, int(max_cached_months))
        self._month_cache: dict[tuple[int, int], dict[date, tuple[str, tuple[int, int]]]] = {}

    @staticmethod
    def _parse_close_hhmm(row: Mapping[str, Any]) -> tuple[int, int]:
        open_obj = row.get("open")
        if isinstance(open_obj, Mapping):
            end_str = str(open_obj.get("end") or "").strip()
            if ":" in end_str:
                parts = end_str.split(":", 1)
                if parts[0].isdigit() and parts[1][:2].isdigit():
                    return int(parts[0]), int(parts[1][:2])
        return 16, 0

    def _load_month(self, year: int, month: int) -> dict[date, tuple[str, tuple[int, int]]]:
        key = (year, month)
        with self._lock:
            cached = self._month_cache.get(key)
            if cached is not None:
                self._month_cache.pop(key)
                self._month_cache[key] = cached
                return cached

        raw = self._feed.get_market_calendar(month=month, year=year).get_input_data()
        cal = raw.get("calendar") if isinstance(raw, Mapping) else None
        days_wrap = cal.get("days") if isinstance(cal, Mapping) else None
        rows = unwrap_tradier_items({"days": days_wrap}, outer_key="days", inner_key="day")
        mapping: dict[date, tuple[str, tuple[int, int]]] = {}
        for row in rows:
            d_str = str(row.get("date") or "").strip()
            status = str(row.get("status") or "").strip().lower()
            if d_str:
                try:
                    mapping[date.fromisoformat(d_str)] = (status, self._parse_close_hhmm(row))
                except ValueError:
                    continue
        if mapping:
            with self._lock:
                self._month_cache.pop(key, None)
                self._month_cache[key] = mapping
                while len(self._month_cache) > self._max_cached_months:
                    oldest_key = next(iter(self._month_cache))
                    self._month_cache.pop(oldest_key, None)
        return mapping

    def is_trading_day(self, calendar_code: str, day: date) -> bool:
        del calendar_code
        month_map = self._load_month(day.year, day.month)
        if day in month_map:
            return month_map[day][0] == "open"
        return day.weekday() < 5

    def next_trading_day(self, calendar_code: str, day: date) -> date:
        cand = day + timedelta(days=1)
        for _ in range(30):
            if self.is_trading_day(calendar_code, cand):
                return cand
            cand += timedelta(days=1)
        return cand

    def previous_trading_day(self, calendar_code: str, day: date) -> date:
        cand = day - timedelta(days=1)
        for _ in range(30):
            if self.is_trading_day(calendar_code, cand):
                return cand
            cand -= timedelta(days=1)
        return cand

    def resolve_trading_day(self, calendar_code: str, timestamp_utc: datetime) -> date:
        ts = (
            timestamp_utc.astimezone(_NY_TZ)
            if timestamp_utc.tzinfo is not None
            else timestamp_utc.replace(tzinfo=ZoneInfo("UTC")).astimezone(_NY_TZ)
        )
        d = ts.date()
        month_map = self._load_month(d.year, d.month)
        if d in month_map:
            status, close_hhmm = month_map[d]
            if status == "open" and (ts.hour, ts.minute) < close_hhmm:
                return d
            return self.next_trading_day(calendar_code, d)
        if d.weekday() < 5 and (ts.hour, ts.minute) < (16, 0):
            return d
        return self.next_trading_day(calendar_code, d)


def create_tradier_stk_symbol_codec() -> TradierSymbolCodec:
    return TradierSymbolCodec("STK")


def create_tradier_opt_symbol_codec() -> TradierSymbolCodec:
    return TradierSymbolCodec("OPT")


def create_tradier_stk_market_stream_port(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___STK",
    **kwargs: Any,
) -> TradierMarketStream:
    return TradierMarketStream(feed=feed, route=route, **kwargs)


def create_tradier_opt_market_stream_port(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___OPT",
    **kwargs: Any,
) -> TradierMarketStream:
    return TradierMarketStream(feed=feed, route=route, **kwargs)


def create_tradier_account_stream_port(
    feed: TradierRequestData | None = None,
    *,
    route: str = "TRADIER___STK",
    **kwargs: Any,
) -> TradierAccountStream:
    return TradierAccountStream(feed=feed, route=route, **kwargs)


def create_tradier_account_session_port(
    feed: TradierRequestData,
    *,
    on_generation_bump: Callable[[], int | None] | None = None,
) -> TradierAccountSessionAdapter:
    return TradierAccountSessionAdapter(feed, on_generation_bump=on_generation_bump)


def create_tradier_market_session_port(
    feed: TradierRequestData,
    stream: MarketStreamPort | None = None,
) -> TradierMarketSessionAdapter:
    return TradierMarketSessionAdapter(feed, stream=stream)


def create_tradier_identity_assurance_port(
    feed: TradierRequestData,
    account_id: str | None = None,
) -> TradierExecutionIdentityAssuranceAdapter:
    return TradierExecutionIdentityAssuranceAdapter(feed, account_id=account_id)


def create_tradier_order_position_evidence_port(
    feed: TradierRequestData,
    account_id: str | None = None,
) -> TradierOrderPositionEvidenceAdapter:
    return TradierOrderPositionEvidenceAdapter(feed, account_id=account_id)


def create_tradier_trading_calendar_port(
    feed: TradierRequestData,
) -> TradierTradingCalendarAdapter:
    return TradierTradingCalendarAdapter(feed)
