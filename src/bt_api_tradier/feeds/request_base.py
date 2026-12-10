"""Real HTTP REST transport & 38-endpoint Brokerage API v1 client (`TradierRequestData`).

Replaces legacy fake `transport.py` and hardcoded `runtime/feed.py` via `HttpEngine`:
- Strict `sandbox` (`https://sandbox.tradier.com/v1`, 60 req/min) vs `live`
  (`https://api.tradier.com/v1`, 120 req/min) separation.
- OAuth 2.0 Bearer authentication (`Authorization: Bearer <token>`, `Accept: application/json`)
  via `TradierBearerSigner`, plus Partner OAuth Basic token exchange/refresh.
- Single-attempt writes (`operation_kind="write"`, `encoding="form"`, `max_attempts == 1`,
  raising `AmbiguousWriteError` on post-connect timeouts or HTTP 5xx).
- Read-only `POST` endpoints (`/markets/quotes`, `/markets/events/session`,
  `/accounts/events/session`, and `/accounts/{id}/orders` with `preview=true`) explicitly tagged
  `operation_kind="read"` so previews and large quote batches never consume write grants.
"""

from __future__ import annotations

import contextlib
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

import httpx
from bt_api_base._compat import Self
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    PayloadEncoding,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    WriteAdmissionDeniedError,
)
from bt_api_base.error import UnifiedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.persistence.canonical_json import canonical_decimal_text
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_tradier.auth import (
    TradierBearerSigner,
    build_oauth_basic_headers,
    extract_tradier_credentials,
    normalize_bearer_token,
    resolve_access_token_from_binding,
    resolve_account_id_from_binding,
)
from bt_api_tradier.containers import (
    TradierAccountData,
    TradierBalanceData,
    TradierBarData,
    TradierOptionContractData,
    TradierOrderBookData,
    TradierOrderData,
    TradierPositionData,
    TradierSymbolData,
    TradierTickerData,
    TradierTradeData,
    extract_tradier_bar_rows,
    extract_tradier_history_trade_rows,
    extract_tradier_option_chain_rows,
    extract_tradier_order_rows,
    extract_tradier_position_rows,
    unwrap_tradier_items,
)
from bt_api_tradier.environment import (
    TradierEndpointConfig,
    TradierEnvironment,
    normalize_and_validate_tradier_path,
    parse_tradier_environment,
    resolve_tradier_endpoints,
    validate_tradier_headers,
    validate_tradier_path_segment,
)
from bt_api_tradier.errors import TradierErrorTranslator, is_tradier_payload_error
from bt_api_tradier.exchange_data import TradierExchangeData
from bt_api_tradier.normalization import (
    derive_tradier_order_tag,
    resolve_tradier_bar_endpoint,
    to_decimal,
)
from bt_api_tradier.symbol_codec import is_occ_option_symbol, parse_occ_option_symbol

__all__ = [
    "TradierRequestData",
    "WireEntryTracker",
    "build_default_tradier_rate_limiter",
]


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def build_default_tradier_rate_limiter(environment: TradierEnvironment = "sandbox") -> RateLimiter:
    """Build Tradier `RateLimiter` matching official quota (120/min live, 60/min sandbox)."""
    per_min = 120 if environment == "live" else 60
    return RateLimiter(
        [
            RateLimitRule(
                name=f"tradier_{environment}_per_minute",
                type=RateLimitType.SLIDING_WINDOW,
                limit=per_min,
                interval=60,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


def _fmt_price(val: Decimal | str | int | None) -> str | None:
    if val is None:
        return None
    if isinstance(val, float | bool):
        raise TypeError(
            "Tradier order prices forbid binary float or bool; pass Decimal, int, or str"
        )
    dec = to_decimal(val, default=None)
    if dec <= Decimal("0"):
        raise ContractError(f"[TRADIER] Order price/stop must be > 0, got {val!r}")
    return canonical_decimal_text(dec)


def _fmt_qty(val: Decimal | str | int) -> str:
    if isinstance(val, float | bool):
        raise TypeError(
            "Tradier order quantities forbid binary float or bool; pass Decimal, int, or str"
        )
    dec = to_decimal(val, default=None)
    if dec <= Decimal("0") or dec != dec.to_integral_value():
        raise ContractError(f"[TRADIER] Order quantity must be a positive integer, got {val!r}")
    return str(int(dec))


def _join_symbols(symbols: str | Sequence[str]) -> str:
    if isinstance(symbols, str):
        parts = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    else:
        parts = [str(s).strip().upper() for s in symbols if str(s).strip()]
    if not parts:
        raise ContractError("[TRADIER] At least one symbol is required")
    return ",".join(parts)


def _wrap_normalize_func(
    fn: Callable[[Any, dict[str, Any]], Any] | None,
) -> Callable[[Any, dict[str, Any]], tuple[Any, bool]] | None:
    if fn is None:
        return None

    def _wrapped(raw: Any, extra: dict[str, Any]) -> tuple[Any, bool]:
        ok = not is_tradier_payload_error(raw)
        if not ok:
            return [], False
        res = fn(raw, extra)
        if isinstance(res, tuple) and len(res) == 2 and isinstance(res[1], bool):
            return res
        return res, True

    return _wrapped


class TradierRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST base feed for Tradier Brokerage API v1."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working = dict(kwargs)
        raw_env = working.pop("environment", None)
        raw_paper = working.pop("paper", None)
        custom_rest_url = working.pop("custom_rest_url", None) or working.pop("base_url", None)
        custom_market_ws_url = working.pop("custom_market_ws_url", None) or working.pop(
            "custom_ws_url", None
        )
        custom_account_ws_url = working.pop("custom_account_ws_url", None)
        allow_env_credentials = bool(working.pop("allow_env_credentials", False))
        sync_transport: httpx.BaseTransport | None = working.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working.pop("async_transport", None)
        allow_mock_in_live = bool(
            working.pop("allow_mock_in_live", isinstance(sync_transport, httpx.MockTransport))
        )
        rate_limiter: RateLimiter | None = working.pop("rate_limiter", None)
        timeout_sec = float(working.pop("timeout_sec", working.get("timeout", 10.0)))
        max_read_retries = int(working.pop("max_read_retries", 2))

        resolved_env = parse_tradier_environment(
            str(raw_env) if raw_env is not None else None,
            paper=raw_paper,
        )
        endpoint_cfg = resolve_tradier_endpoints(
            resolved_env,
            paper=raw_paper,
            custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
            custom_market_ws_url=(
                str(custom_market_ws_url) if custom_market_ws_url is not None else None
            ),
            custom_account_ws_url=(
                str(custom_account_ws_url) if custom_account_ws_url is not None else None
            ),
            allow_mock_in_live=allow_mock_in_live,
        )
        binding = extract_tradier_credentials(
            working,
            environment=endpoint_cfg.environment,
            allow_env_fallback=allow_env_credentials,
        )

        asset_type = str(working.get("asset_type") or "STK").strip().upper()
        working.setdefault("exchange_name", f"TRADIER___{asset_type}")
        super().__init__(data_queue, **working)
        # Immediately close base Feed's unused legacy HttpClient pool to avoid ResourceWarning
        self._http_client.close()

        try:
            self.asset_type = asset_type
            self._environment: TradierEnvironment = endpoint_cfg.environment
            self.paper: bool = endpoint_cfg.environment != "live"
            self._endpoint_config: TradierEndpointConfig = endpoint_cfg
            self._params = TradierExchangeData(
                asset_type=self.asset_type,
                environment=endpoint_cfg.environment,
                custom_rest_url=endpoint_cfg.rest_base_url if not allow_mock_in_live else None,
            )
            self._params.rest_url = endpoint_cfg.rest_base_url
            self._credential_binding: CredentialBinding = binding
            self._signer = TradierBearerSigner()
            self._rate_limiter = (
                rate_limiter
                if rate_limiter is not None
                else build_default_tradier_rate_limiter(endpoint_cfg.environment)
            )
            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self.http_engine = HttpEngine(
                venue="TRADIER",
                base_url=endpoint_cfg.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                signer=self._signer,
                transport=sync_transport,
            )
            self.async_http_engine = AsyncHttpEngine(
                venue="TRADIER",
                base_url=endpoint_cfg.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                signer=self._signer,
                transport=async_transport,
            )
            self._wire_local = threading.local()
            self._session_lock = threading.RLock()
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                if hasattr(self, "http_engine"):
                    self.http_engine.close()
            raise

    @property
    def credential_binding(self) -> CredentialBinding:
        return self._credential_binding

    @property
    def environment(self) -> TradierEnvironment:
        return self._environment

    @property
    def endpoint_config(self) -> TradierEndpointConfig:
        return self._endpoint_config

    @property
    def account_id(self) -> str:
        return resolve_account_id_from_binding(self._credential_binding) or ""

    @property
    def is_closed(self) -> bool:
        return self._is_closed

    def has_credentials(self) -> bool:
        if self._is_closed:
            return False
        return resolve_access_token_from_binding(self._credential_binding) is not None

    def is_connected(self) -> bool:
        return self._connected and not self._is_closed

    def connect(self) -> None:
        if self._is_closed:
            raise ContractError("[TRADIER] Cannot reconnect a closed TradierRequestData instance")
        self._connected = True

    def disconnect(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        super().disconnect()

    async def aclose(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        await self.async_http_engine.aclose()
        super().disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.disconnect()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def get_environment_info(self) -> dict[str, Any]:
        return {
            "venue": "TRADIER",
            "environment": self._environment,
            "paper": self.paper,
            "rest_base_url": self._endpoint_config.rest_base_url,
            "market_ws_url": self._endpoint_config.market_ws_url,
            "account_ws_url": self._endpoint_config.account_ws_url,
            "stream_http_base_url": self._endpoint_config.stream_http_base_url,
            "rate_limit_per_min": self._endpoint_config.rate_limit_per_min,
            "streaming_supported": self._endpoint_config.streaming_supported,
            "delayed_market_data": self._endpoint_config.delayed_market_data,
            "verified": True,
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return TradierErrorTranslator.translate(dict(payload), "TRADIER")

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _require_account_id(self, account_id: str | None = None) -> str:
        raw_candidate = account_id if account_id is not None else self.account_id
        if raw_candidate is None or not str(raw_candidate).strip():
            raise WriteAdmissionDeniedError(
                "[TRADIER] Missing account_id for account-scoped endpoint"
            )
        return validate_tradier_path_segment(raw_candidate, label="account_id")

    def _prepare_request_target(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None,
        path_params: Mapping[str, str] | None,
        params: Mapping[str, Any] | None,
        headers: Mapping[str, str] | None,
    ) -> tuple[str, str, dict[str, Any] | None, dict[str, str]]:
        if not isinstance(endpoint_key_or_path, str):
            raise ContractError("[TRADIER] endpoint_key_or_path must be a string")
        safe_path_params = (
            {
                str(k): validate_tradier_path_segment(v, label=str(k))
                for k, v in path_params.items()
            }
            if path_params
            else {}
        )
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            template = self._params.get_rest_path(endpoint_key_or_path)
            try:
                formatted = template.format(**safe_path_params)
            except KeyError as exc:
                raise ContractError(
                    f"[TRADIER] Missing required path parameter {exc} for {endpoint_key_or_path!r}"
                ) from exc
            resolved_path, inline_q = normalize_and_validate_tradier_path(formatted)
        else:
            resolved_method = (method or "GET").upper()
            resolved_path, inline_q = normalize_and_validate_tradier_path(endpoint_key_or_path)

        merged_params: dict[str, Any] = dict(inline_q)
        if params:
            merged_params.update(dict(params))
        eff_params = merged_params if merged_params else None
        req_headers = validate_tradier_headers(
            {"Accept": "application/json", **(dict(headers) if headers else {})}
        )
        return resolved_method, resolved_path, eff_params, req_headers

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        signed: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute a synchronous Tradier REST API request via `HttpEngine`."""
        if self._is_closed:
            raise ContractError("[TRADIER] TradierRequestData is already closed")
        if signed and not self.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[TRADIER] Missing Bearer access_token for {endpoint_key_or_path!r}"
            )
        resolved_method, resolved_path, eff_params, req_headers = self._prepare_request_target(
            endpoint_key_or_path,
            method=method,
            path_params=path_params,
            params=params,
            headers=headers,
        )
        eff_encoding: PayloadEncoding = (
            encoding
            if encoding is not None
            else ("form" if resolved_method in {"POST", "PUT"} else "query")
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=signed,
        )
        self._mark_wire_entered()
        raw_resp = self.http_engine.request(
            spec,
            params=eff_params,
            body=body if resolved_method in {"POST", "PUT"} else None,
            headers=req_headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(
            raw_resp,
            merged_extra,
            normalize_func=_wrap_normalize_func(normalize_func),
        )

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        signed: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute an asynchronous Tradier REST API request via `AsyncHttpEngine`."""
        if self._is_closed:
            raise ContractError("[TRADIER] TradierRequestData is already closed")
        if signed and not self.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[TRADIER] Missing Bearer access_token for {endpoint_key_or_path!r}"
            )
        resolved_method, resolved_path, eff_params, req_headers = self._prepare_request_target(
            endpoint_key_or_path,
            method=method,
            path_params=path_params,
            params=params,
            headers=headers,
        )
        eff_encoding: PayloadEncoding = (
            encoding
            if encoding is not None
            else ("form" if resolved_method in {"POST", "PUT"} else "query")
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=signed,
        )
        self._mark_wire_entered()
        raw_resp = await self.async_http_engine.request(
            spec,
            params=eff_params,
            body=body if resolved_method in {"POST", "PUT"} else None,
            headers=req_headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(
            raw_resp,
            merged_extra,
            normalize_func=_wrap_normalize_func(normalize_func),
        )

    # ------------------------------------------------------------------
    # 1. Partner OAuth 2.0 & User Profile
    # ------------------------------------------------------------------
    def get_oauth_authorize_url(
        self,
        *,
        client_id: str | None = None,
        scope: str = "read,write,market,trade,stream",
        state: str | None = None,
    ) -> str:
        """Build Partner OAuth 2.0 browser redirect URL (`GET /v1/oauth/authorize`)."""
        cid = str(
            client_id or self._credential_binding.public_metadata.get("client_id") or ""
        ).strip()
        if not cid:
            raise ContractError("[TRADIER] client_id is required to build OAuth authorize URL")
        q: dict[str, str] = {"client_id": cid, "scope": scope}
        if state:
            q["state"] = state
        return f"{self._endpoint_config.rest_base_url}/oauth/authorize?{urlencode(q)}"

    def _update_session_tokens(
        self,
        *,
        access_token: str | None = None,
        refresh_token: str | None = None,
        account_id: str | None = None,
    ) -> None:
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            meta = dict(self._credential_binding.public_metadata)
            tok = (
                normalize_bearer_token(access_token) if access_token else extra.get("access_token")
            )
            if tok:
                extra["access_token"] = tok
            if refresh_token and refresh_token.strip():
                extra["refresh_token"] = refresh_token.strip()
            if account_id and account_id.strip():
                meta["account_id"] = account_id.strip()
            self._credential_binding = CredentialBinding(
                venue="TRADIER",
                api_key=str(tok) if tok else self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=meta,
            )
            self.http_engine.binding = self._credential_binding
            self.async_http_engine.binding = self._credential_binding

    def exchange_oauth_access_token(
        self,
        *,
        code: str,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> RequestData:
        """Call Partner OAuth `POST /oauth/accesstoken` using HTTP Basic credentials."""
        if (
            not isinstance(code, str)
            or not code.strip()
            or "\r" in code
            or "\n" in code
            or "\x00" in code
            or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in code.strip())
        ):
            raise ContractError("[TRADIER] OAuth authorization code must be a non-empty token")
        clean_code = code.strip()
        cid = str(
            client_id or self._credential_binding.public_metadata.get("client_id") or ""
        ).strip()
        csec = str(
            client_secret
            or self._credential_binding.extra_secrets.get("client_secret")
            or self._credential_binding.api_secret
            or ""
        ).strip()
        basic_headers = build_oauth_basic_headers(client_id=cid, client_secret=csec)
        resp = self.request(
            "oauth_access_token",
            body={"grant_type": "authorization_code", "code": clean_code},
            headers=basic_headers,
            operation_kind="write",
            signed=False,
        )
        raw = resp.get_input_data()
        if (
            isinstance(raw, Mapping)
            and not is_tradier_payload_error(raw)
            and raw.get("access_token")
        ):
            self._update_session_tokens(
                access_token=str(raw["access_token"]),
                refresh_token=(str(raw["refresh_token"]) if raw.get("refresh_token") else None),
            )
        return resp

    def refresh_oauth_access_token(
        self,
        *,
        refresh_token: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> RequestData:
        """Call Partner OAuth `POST /oauth/refreshtoken` using HTTP Basic credentials."""
        rt = str(
            refresh_token or self._credential_binding.extra_secrets.get("refresh_token") or ""
        ).strip()
        if not rt:
            raise WriteAdmissionDeniedError("[TRADIER] Missing refresh_token for OAuth refresh")
        cid = str(
            client_id or self._credential_binding.public_metadata.get("client_id") or ""
        ).strip()
        csec = str(
            client_secret
            or self._credential_binding.extra_secrets.get("client_secret")
            or self._credential_binding.api_secret
            or ""
        ).strip()
        basic_headers = build_oauth_basic_headers(client_id=cid, client_secret=csec)
        resp = self.request(
            "oauth_refresh_token",
            body={"grant_type": "refresh_token", "refresh_token": rt},
            headers=basic_headers,
            operation_kind="write",
            signed=False,
        )
        raw = resp.get_input_data()
        if (
            isinstance(raw, Mapping)
            and not is_tradier_payload_error(raw)
            and raw.get("access_token")
        ):
            self._update_session_tokens(
                access_token=str(raw["access_token"]),
                refresh_token=(str(raw["refresh_token"]) if raw.get("refresh_token") else rt),
            )
        return resp

    def get_user_profile(self) -> RequestData:
        """Call `GET /user/profile` returning user profile and linked brokerage accounts."""
        return self.request(
            "get_user_profile",
            normalize_func=lambda raw, extra: [
                TradierAccountData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    # ------------------------------------------------------------------
    # 2. Accounts, Balances, Positions, History, Gain/Loss, Orders
    # ------------------------------------------------------------------
    def get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/balances` normalized to `[TradierBalanceData]`."""
        del symbol, kwargs
        acct = self._require_account_id(account_id)
        return self.request(
            "get_account_balances",
            path_params={"account_id": acct},
            extra_data={
                "symbol_name": "USD",
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            normalize_func=lambda raw, extra: [
                TradierBalanceData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    account_id=acct,
                ).init_data()
            ],
        )

    def get_account(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/balances` normalized to `[TradierAccountData]`."""
        del symbol, kwargs
        acct = self._require_account_id(account_id)
        return self.request(
            "get_account_balances",
            path_params={"account_id": acct},
            extra_data={
                "symbol_name": "USD",
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            normalize_func=lambda raw, extra: [
                TradierAccountData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    account_id=acct,
                ).init_data()
            ],
        )

    def get_historical_balances(
        self,
        *,
        period: str = "MONTH",
        account_id: str | None = None,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/historical-balances` (`DAY|WEEK|MONTH|YEAR|ALL`)."""
        acct = self._require_account_id(account_id)
        return self.request(
            "get_historical_balances",
            path_params={"account_id": acct},
            params={"period": str(period or "MONTH").strip().upper()},
        )

    def get_positions(
        self,
        *,
        account_id: str | None = None,
        symbol: str | None = None,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/positions` returning `[TradierPositionData, ...]`."""
        acct = self._require_account_id(account_id)
        want_sym = str(symbol).strip().upper() if symbol else None

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierPositionData]:
            rows = extract_tradier_position_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            out: list[TradierPositionData] = []
            for r in rows:
                sym = str(r.get("symbol") or "").strip().upper()
                if want_sym and sym != want_sym:
                    continue
                out.append(TradierPositionData(r, sym, at, has_been_json_encoded=True).init_data())
            return out

        return self.request(
            "get_account_positions",
            path_params={"account_id": acct},
            normalize_func=_norm,
        )

    def get_position(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Alias of `get_positions` satisfying `Feed.get_position` contract."""
        del extra_data, kwargs
        return self.get_positions(
            account_id=account_id,
            symbol=str(symbol).strip().upper() if symbol else None,
        )

    def get_account_history(
        self,
        *,
        account_id: str | None = None,
        page: int | None = None,
        limit: int | None = None,
        activity_type: str | None = None,
        start: str | None = None,
        end: str | None = None,
        symbol: str | None = None,
        exact_match: bool | None = None,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/history`."""
        acct = self._require_account_id(account_id)
        params: dict[str, Any] = {}
        if page is not None:
            params["page"] = int(page)
        if limit is not None:
            params["limit"] = int(limit)
        if activity_type:
            params["type"] = activity_type
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        if symbol:
            params["symbol"] = symbol.strip().upper()
        if exact_match is not None:
            params["exactMatch"] = "true" if exact_match else "false"
        return self.request(
            "get_account_history",
            path_params={"account_id": acct},
            params=params or None,
        )

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        limit: int | None = None,
        start: str | None = None,
        end: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Fetch executed trades via `GET /accounts/{account_id}/history?type=trade,option`."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        want_sym = str(symbol).strip().upper() if symbol else None
        eff_limit = limit if limit is not None else count
        eff_start = start or (str(start_time) if start_time is not None else None)
        eff_end = end or (str(end_time) if end_time is not None else None)
        params: dict[str, Any] = {"type": "trade,option"}
        if eff_limit is not None:
            params["limit"] = int(eff_limit)
        if eff_start:
            params["start"] = eff_start
        if eff_end:
            params["end"] = eff_end
        if want_sym:
            params["symbol"] = want_sym

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierTradeData]:
            rows = extract_tradier_history_trade_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            return [
                TradierTradeData(r, want_sym or "", at, has_been_json_encoded=True).init_data()
                for r in rows
            ]

        return self.request(
            "get_account_history",
            path_params={"account_id": acct},
            params=params,
            normalize_func=_norm,
        )

    def get_gainloss(
        self,
        *,
        account_id: str | None = None,
        page: int | None = None,
        limit: int | None = None,
        sort_by: str | None = None,
        sort: str | None = None,
        start: str | None = None,
        end: str | None = None,
        symbol: str | None = None,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/gainloss` for realized closed positions."""
        acct = self._require_account_id(account_id)
        params: dict[str, Any] = {}
        if page is not None:
            params["page"] = int(page)
        if limit is not None:
            params["limit"] = int(limit)
        if sort_by:
            params["sortBy"] = sort_by
        if sort:
            params["sort"] = sort
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        if symbol:
            params["symbol"] = symbol.strip().upper()
        return self.request(
            "get_account_gainloss",
            path_params={"account_id": acct},
            params=params or None,
        )

    def get_orders(
        self,
        *,
        account_id: str | None = None,
        include_tags: bool = True,
        page: int | None = None,
        filter_status: str | None = None,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/orders` (`includeTags=true`)."""
        acct = self._require_account_id(account_id)
        params: dict[str, Any] = {"includeTags": "true" if include_tags else "false"}
        if page is not None:
            params["page"] = int(page)
        if filter_status:
            params["filter"] = filter_status

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierOrderData]:
            rows = extract_tradier_order_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            return [
                TradierOrderData(
                    r,
                    str(r.get("option_symbol") or r.get("symbol") or ""),
                    at,
                    has_been_json_encoded=True,
                ).init_data()
                for r in rows
            ]

        return self.request(
            "get_account_orders",
            path_params={"account_id": acct},
            params=params,
            normalize_func=_norm,
        )

    def get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/orders?includeTags=true` filtering active orders."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        want_sym = str(symbol).strip().upper() if symbol else None
        active_raw = {
            "open",
            "partially_filled",
            "pending",
            "calculated",
            "held",
            "accepted_for_bidding",
        }

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierOrderData]:
            rows = extract_tradier_order_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            out: list[TradierOrderData] = []
            for r in rows:
                st = str(r.get("status") or "").strip().lower()
                if st not in active_raw:
                    continue
                r_sym = str(r.get("option_symbol") or r.get("symbol") or "").strip().upper()
                if want_sym and want_sym not in {
                    r_sym,
                    str(r.get("symbol") or "").strip().upper(),
                }:
                    continue
                out.append(TradierOrderData(r, r_sym, at, has_been_json_encoded=True).init_data())
            return out

        return self.request(
            "get_account_orders",
            path_params={"account_id": acct},
            params={"includeTags": "true"},
            normalize_func=_norm,
        )

    def query_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        include_tags: bool = True,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /accounts/{account_id}/orders/{order_id}?includeTags=true`."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] query_order requires a non-empty order_id")
        sym_str = str(symbol or "").strip().upper()
        return self.request(
            "get_single_order",
            path_params={"account_id": acct, "order_id": oid},
            params={"includeTags": "true" if include_tags else "false"},
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    sym_str,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    # ------------------------------------------------------------------
    # 3. Position Groups
    # ------------------------------------------------------------------
    def get_position_groups(self, *, account_id: str | None = None) -> RequestData:
        acct = self._require_account_id(account_id)
        return self.request("get_position_groups", path_params={"account_id": acct})

    def create_position_group(
        self,
        *,
        label: str,
        symbols: str | Sequence[str],
        account_id: str | None = None,
    ) -> RequestData:
        acct = self._require_account_id(account_id)
        return self.request(
            "create_position_group",
            path_params={"account_id": acct},
            body={"label": str(label).strip(), "symbols": _join_symbols(symbols)},
            operation_kind="write",
        )

    def update_position_group(
        self,
        group_id: str,
        *,
        label: str,
        symbols: str | Sequence[str],
        account_id: str | None = None,
    ) -> RequestData:
        acct = self._require_account_id(account_id)
        gid = str(group_id or "").strip()
        if not gid:
            raise ContractError("[TRADIER] group_id is required")
        return self.request(
            "update_position_group",
            path_params={"account_id": acct, "group_id": gid},
            body={"label": str(label).strip(), "symbols": _join_symbols(symbols)},
            operation_kind="write",
        )

    def delete_position_group(
        self,
        group_id: str,
        *,
        account_id: str | None = None,
    ) -> RequestData:
        acct = self._require_account_id(account_id)
        gid = str(group_id or "").strip()
        if not gid:
            raise ContractError("[TRADIER] group_id is required")
        return self.request(
            "delete_position_group",
            path_params={"account_id": acct, "group_id": gid},
            operation_kind="write",
        )

    # ------------------------------------------------------------------
    # 4. Trading (Equity, Option, Multileg, Combo, OTO/OCO/OTOCO, Preview, Change, Cancel)
    # ------------------------------------------------------------------
    def _submit_order_form(
        self,
        form_body: dict[str, Any],
        *,
        account_id: str | None = None,
        symbol_name: str = "",
        preview: bool = False,
        client_order_id: str | None = None,
    ) -> RequestData:
        acct = self._require_account_id(account_id)
        body = {k: v for k, v in form_body.items() if v is not None}
        if preview:
            body["preview"] = "true"
        op_kind: OperationKind = "read" if preview else "write"
        ep_key = "preview_order" if preview else "place_order"
        return self.request(
            ep_key,
            path_params={"account_id": acct},
            body=body,
            operation_kind=op_kind,
            encoding="form",
            client_order_id=client_order_id,
            normalize_func=None
            if preview
            else lambda raw, extra: [
                TradierOrderData(
                    raw,
                    symbol_name,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    def place_equity_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: Decimal | int | str,
        order_type: str = "limit",
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Place or preview a `class=equity` order via `POST /accounts/{account_id}/orders`."""
        sym = str(symbol or "").strip().upper()
        if not sym or is_occ_option_symbol(sym):
            raise ContractError(f"[TRADIER] Invalid equity symbol {symbol!r}")
        norm_side = str(side or "").strip().lower()
        if norm_side not in {"buy", "buy_to_cover", "sell", "sell_short"}:
            raise ContractError(f"[TRADIER] Invalid equity side {side!r}")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit"}:
            raise ContractError(f"[TRADIER] Invalid equity order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} order requires stop")

        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "equity",
            "symbol": sym,
            "side": norm_side,
            "quantity": _fmt_qty(quantity),
            "type": norm_type,
            "duration": norm_dur,
            "price": px_str,
            "stop": stop_str,
            "tag": valid_tag,
        }
        return self._submit_order_form(
            body,
            account_id=account_id,
            symbol_name=sym,
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    def place_option_order(
        self,
        *,
        option_symbol: str,
        side: str,
        quantity: Decimal | int | str,
        order_type: str = "limit",
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        underlying: str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Place or preview a single-leg `class=option` order (`POST /accounts/{id}/orders`)."""
        parsed = parse_occ_option_symbol(option_symbol)
        und = str(underlying or parsed.underlying).strip().upper()
        norm_side = str(side or "").strip().lower()
        if norm_side not in {"buy_to_open", "buy_to_close", "sell_to_open", "sell_to_close"}:
            raise ContractError(f"[TRADIER] Invalid option side {side!r}")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit"}:
            raise ContractError(f"[TRADIER] Invalid option order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} option order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} option order requires stop")

        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "option",
            "symbol": und,
            "option_symbol": parsed.occ_symbol,
            "side": norm_side,
            "quantity": _fmt_qty(quantity),
            "type": norm_type,
            "duration": norm_dur,
            "price": px_str,
            "stop": stop_str,
            "tag": valid_tag,
        }
        return self._submit_order_form(
            body,
            account_id=account_id,
            symbol_name=parsed.occ_symbol,
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    def place_multileg_order(
        self,
        *,
        symbol: str,
        order_type: str,
        duration: str,
        legs: Sequence[Mapping[str, Any]],
        price: Decimal | int | str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Place or preview a `class=multileg` option spread order (2-4 legs)."""
        if len(legs) < 2:
            raise ContractError("[TRADIER] Multileg order requires at least 2 option legs")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "debit", "credit", "even"}:
            raise ContractError(f"[TRADIER] Invalid multileg type {order_type!r}")
        px_str = _fmt_price(price)
        if norm_type in {"debit", "credit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} multileg order requires net price")
        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "multileg",
            "symbol": str(symbol).strip().upper(),
            "type": norm_type,
            "duration": str(duration).strip().lower(),
            "price": px_str,
            "tag": valid_tag,
        }
        for idx, leg in enumerate(legs):
            occ = parse_occ_option_symbol(str(leg["option_symbol"])).occ_symbol
            body[f"option_symbol[{idx}]"] = occ
            body[f"side[{idx}]"] = str(leg["side"]).strip().lower()
            body[f"quantity[{idx}]"] = _fmt_qty(leg["quantity"])
        return self._submit_order_form(
            body,
            account_id=account_id,
            symbol_name=str(symbol).strip().upper(),
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    def place_combo_order(
        self,
        *,
        symbol: str,
        order_type: str,
        duration: str,
        legs: Sequence[Mapping[str, Any]],
        price: Decimal | int | str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Place or preview a `class=combo` (equity + option legs) order."""
        if len(legs) < 2:
            raise ContractError("[TRADIER] Combo order requires at least 2 legs")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "debit", "credit", "even"}:
            raise ContractError(f"[TRADIER] Invalid combo type {order_type!r}")
        px_str = _fmt_price(price)
        if norm_type in {"debit", "credit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} combo order requires net price")
        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "combo",
            "symbol": str(symbol).strip().upper(),
            "type": norm_type,
            "duration": str(duration).strip().lower(),
            "price": px_str,
            "tag": valid_tag,
        }
        for idx, leg in enumerate(legs):
            opt_sym = leg.get("option_symbol")
            body[f"option_symbol[{idx}]"] = (
                parse_occ_option_symbol(str(opt_sym)).occ_symbol if opt_sym else None
            )
            body[f"side[{idx}]"] = str(leg["side"]).strip().lower()
            body[f"quantity[{idx}]"] = _fmt_qty(leg["quantity"])
        return self._submit_order_form(
            body,
            account_id=account_id,
            symbol_name=str(symbol).strip().upper(),
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    def place_advanced_order(
        self,
        *,
        order_class: str,
        duration: str,
        legs: Sequence[Mapping[str, Any]],
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Place or preview `oto`, `oco`, or `otoco` conditional/bracket orders."""
        cls_norm = str(order_class or "").strip().lower()
        if cls_norm not in {"oto", "oco", "otoco"}:
            raise ContractError(f"[TRADIER] Invalid advanced order class {order_class!r}")
        min_legs = 3 if cls_norm == "otoco" else 2
        if len(legs) < min_legs:
            raise ContractError(f"[TRADIER] {cls_norm} order requires at least {min_legs} legs")
        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": cls_norm,
            "duration": str(duration).strip().lower(),
            "tag": valid_tag,
        }
        for idx, leg in enumerate(legs):
            body[f"symbol[{idx}]"] = str(leg["symbol"]).strip().upper()
            if leg.get("option_symbol"):
                body[f"option_symbol[{idx}]"] = parse_occ_option_symbol(
                    str(leg["option_symbol"])
                ).occ_symbol
            body[f"quantity[{idx}]"] = _fmt_qty(leg["quantity"])
            body[f"type[{idx}]"] = str(leg["type"]).strip().lower()
            body[f"side[{idx}]"] = str(leg["side"]).strip().lower()
            if leg.get("duration"):
                body[f"duration[{idx}]"] = str(leg["duration"]).strip().lower()
            if leg.get("price") is not None:
                body[f"price[{idx}]"] = _fmt_price(leg["price"])
            if leg.get("stop") is not None:
                body[f"stop[{idx}]"] = _fmt_price(leg["stop"])
        return self._submit_order_form(
            body,
            account_id=account_id,
            symbol_name=str(legs[0]["symbol"]).strip().upper(),
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    def place_oto_order(self, **kwargs: Any) -> RequestData:
        return self.place_advanced_order(order_class="oto", **kwargs)

    def place_oco_order(self, **kwargs: Any) -> RequestData:
        return self.place_advanced_order(order_class="oco", **kwargs)

    def place_otoco_order(self, **kwargs: Any) -> RequestData:
        return self.place_advanced_order(order_class="otoco", **kwargs)

    def preview_order(self, **kwargs: Any) -> RequestData:
        """Preview any equity or option order with `preview=true` (`operation_kind='read'`)."""
        kwargs["preview"] = True
        if kwargs.get("option_symbol") or is_occ_option_symbol(str(kwargs.get("symbol") or "")):
            opt_sym = str(kwargs.pop("option_symbol", None) or kwargs.pop("symbol"))
            return self.place_option_order(option_symbol=opt_sym, **kwargs)
        return self.place_equity_order(**kwargs)

    def make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Unified `Feed.make_order` dispatching to `place_option_order` or `place_equity_order`."""
        del extra_data
        if post_only:
            raise CapabilityNotSupportedError(
                "[TRADIER] Tradier Brokerage API does not support post_only orders"
            )
        sym_str = str(symbol or "").strip().upper()
        raw_side = str(kwargs.pop("side", "buy")).strip().lower()
        duration = str(kwargs.pop("duration", "day")).strip().lower()
        stop_arg = kwargs.pop("stop", None)
        stop_px_arg = kwargs.pop("stop_price", None)
        stop = stop_arg if stop_arg is not None else stop_px_arg
        acct = kwargs.pop("account_id", None)
        preview = bool(kwargs.pop("preview", False))
        tag = kwargs.pop("tag", None)
        underlying = kwargs.pop("underlying", None)
        if kwargs:
            raise ContractError(
                f"[TRADIER] Unsupported make_order keyword arguments: {sorted(kwargs)}"
            )

        is_close = str(offset or "open").strip().lower() in {
            "close",
            "closetoday",
            "closeyesterday",
        }
        if self.asset_type == "OPT" or is_occ_option_symbol(sym_str):
            if raw_side in {"buy_to_open", "buy_to_close", "sell_to_open", "sell_to_close"}:
                opt_side = raw_side
            elif raw_side.startswith("sell"):
                opt_side = "sell_to_close" if is_close else "sell_to_open"
            else:
                opt_side = "buy_to_close" if is_close else "buy_to_open"
            return self.place_option_order(
                option_symbol=sym_str,
                side=opt_side,
                quantity=volume,
                order_type=order_type,
                duration=duration,
                price=price,
                stop=stop,
                underlying=underlying,
                tag=tag,
                preview=preview,
                account_id=acct,
                client_order_id=client_order_id,
            )

        if raw_side in {"buy", "buy_to_cover", "sell", "sell_short"}:
            eq_side = raw_side
        elif raw_side.startswith("sell"):
            eq_side = "sell"
        else:
            eq_side = "buy_to_cover" if is_close else "buy"

        return self.place_equity_order(
            symbol=sym_str,
            side=eq_side,
            quantity=volume,
            order_type=order_type,
            duration=duration,
            price=price,
            stop=stop,
            tag=tag,
            preview=preview,
            account_id=acct,
            client_order_id=client_order_id,
        )

    def modify_order(
        self,
        order_id: str,
        *,
        order_type: str,
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        quantity: Any = None,
        account_id: str | None = None,
        symbol: str = "",
    ) -> RequestData:
        """Call `PUT /accounts/{account_id}/orders/{order_id}` (Change Order).

        Official Tradier Change Order spec (`https://docs.tradier.com/brokerage-api/trading/change-order`):
        `type`, `duration`, `price`, and `stop` modify in-place; `quantity` is NOT modifiable.
        """
        if quantity is not None:
            raise CapabilityNotSupportedError(
                "[TRADIER] Official Tradier Change Order (PUT /orders/{id}) does not support "
                "modifying quantity; cancel and place a new order instead."
            )
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] modify_order requires a non-empty order_id")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit", "debit", "credit"}:
            raise ContractError(f"[TRADIER] Invalid modify_order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid modify_order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit", "debit", "credit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} modify_order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} modify_order requires stop")

        body: dict[str, Any] = {
            "type": norm_type,
            "duration": norm_dur,
        }
        if px_str is not None:
            body["price"] = px_str
        if stop_str is not None:
            body["stop"] = stop_str

        return self.request(
            "modify_order",
            path_params={"account_id": acct, "order_id": oid},
            body=body,
            operation_kind="write",
            encoding="form",
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    symbol,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call `DELETE /accounts/{account_id}/orders/{order_id}`."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] cancel_order requires a non-empty order_id")
        sym_str = str(symbol or "").strip().upper()
        return self.request(
            "cancel_order",
            path_params={"account_id": acct, "order_id": oid},
            operation_kind="write",
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    sym_str,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    is_cancel_ack=True,
                ).init_data()
            ],
        )

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[TRADIER] Official Tradier Brokerage API provides no bulk cancel_all endpoint; "
            "cancel open orders individually via cancel_order()"
        )

    # ------------------------------------------------------------------
    # 5. Market Data & Historical Bars
    # ------------------------------------------------------------------
    def get_quotes(
        self,
        symbols: str | Sequence[str],
        *,
        greeks: bool = False,
        include_lot_size: bool = False,
    ) -> RequestData:
        """Call `GET /markets/quotes` for one or more equity/ETF/option symbols."""
        joined = _join_symbols(symbols)
        params: dict[str, Any] = {"symbols": joined}
        if greeks:
            params["greeks"] = "true"
        if include_lot_size:
            params["includeLotSize"] = "true"
        return self.request(
            "get_quotes",
            params=params,
            normalize_func=lambda raw, extra: [
                TradierTickerData(
                    r,
                    str(r.get("symbol") or ""),
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
            ],
        )

    def post_quotes(
        self,
        symbols: str | Sequence[str],
        *,
        greeks: bool = False,
        include_lot_size: bool = False,
    ) -> RequestData:
        """Call `POST /markets/quotes` (`operation_kind='read'`) for large symbol batches."""
        joined = _join_symbols(symbols)
        body: dict[str, Any] = {"symbols": joined}
        if greeks:
            body["greeks"] = "true"
        if include_lot_size:
            body["includeLotSize"] = "true"
        return self.request(
            "post_quotes",
            body=body,
            operation_kind="read",
            encoding="form",
            normalize_func=lambda raw, extra: [
                TradierTickerData(
                    r,
                    str(r.get("symbol") or ""),
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
            ],
        )

    def get_tick(
        self,
        symbol: Any,
        extra_data: Any = None,
        *,
        greeks: bool = False,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /markets/quotes` for a single symbol normalized to `[TradierTickerData]`."""
        del extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] get_tick requires a non-empty symbol")
        return self.get_quotes(sym, greeks=greeks)

    def get_depth(
        self,
        symbol: Any,
        count: int = 1,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call `GET /markets/quotes` normalized to Level-1 NBBO `[TradierOrderBookData]`."""
        del count, extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] get_depth requires a non-empty symbol")
        return self.request(
            "get_quotes",
            params={"symbols": sym},
            normalize_func=lambda raw, extra: [
                TradierOrderBookData(
                    raw,
                    sym,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    def get_historical_pricing(
        self,
        symbol: str,
        *,
        interval: str = "daily",
        start: str | None = None,
        end: str | None = None,
        session_filter: str | None = None,
    ) -> RequestData:
        """Call `GET /markets/history` (`daily`, `weekly`, `monthly`)."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] symbol is required")
        params: dict[str, Any] = {"symbol": sym, "interval": interval}
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        if session_filter:
            params["session_filter"] = session_filter
        return self.request(
            "get_history",
            params=params,
            normalize_func=lambda raw, extra: [
                TradierBarData(
                    r,
                    sym,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in extract_tradier_bar_rows(raw)
            ],
        )

    def get_timesales(
        self,
        symbol: str,
        *,
        interval: str = "1min",
        start: str | None = None,
        end: str | None = None,
        session_filter: str = "all",
    ) -> RequestData:
        """Call `GET /markets/timesales` (`tick`, `1min`, `5min`, `15min`)."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] symbol is required")
        params: dict[str, Any] = {
            "symbol": sym,
            "interval": interval,
            "session_filter": session_filter,
        }
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        return self.request(
            "get_timesales",
            params=params,
            normalize_func=lambda raw, extra: [
                TradierBarData(
                    r,
                    sym,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in extract_tradier_bar_rows(raw)
            ],
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        *,
        start: str | None = None,
        end: str | None = None,
        session_filter: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Route `1m`/`5m`/`15m` to `timesales` and `1d`/`1w`/`1M` to `/markets/history`."""
        del extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] get_kline requires a non-empty symbol")
        endpoint_kind, native_interval = resolve_tradier_bar_endpoint(period)
        max_items = max(1, int(count))

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierBarData]:
            rows = extract_tradier_bar_rows(raw)
            sliced = rows[-max_items:]
            at = str(extra.get("asset_type") or self.asset_type)
            return [
                TradierBarData(r, sym, at, has_been_json_encoded=True).init_data() for r in sliced
            ]

        if endpoint_kind == "timesales":
            params: dict[str, Any] = {
                "symbol": sym,
                "interval": native_interval,
                "session_filter": session_filter or "all",
            }
            if start:
                params["start"] = start
            if end:
                params["end"] = end
            return self.request("get_timesales", params=params, normalize_func=_norm)

        hist_params: dict[str, Any] = {"symbol": sym, "interval": native_interval}
        if start:
            hist_params["start"] = start
        if end:
            hist_params["end"] = end
        if session_filter:
            hist_params["session_filter"] = session_filter
        return self.request("get_history", params=hist_params, normalize_func=_norm)

    def get_etb_securities(self) -> RequestData:
        """Call `GET /markets/etb` for Easy-to-Borrow shortable securities."""
        return self.request(
            "get_etb",
            normalize_func=lambda raw, _extra: [
                TradierSymbolData(r, has_been_json_encoded=True).init_data()
                for r in unwrap_tradier_items(raw, outer_key="securities", inner_key="security")
            ],
        )

    def get_market_clock(self, *, delayed: bool | None = None) -> RequestData:
        """Call `GET /markets/clock` for current US market session state."""
        params: dict[str, Any] = {}
        if delayed is not None:
            params["delayed"] = "true" if delayed else "false"
        return self.request("get_clock", params=params or None)

    def get_market_calendar(
        self,
        *,
        month: int | None = None,
        year: int | None = None,
    ) -> RequestData:
        """Call `GET /markets/calendar` for US equity/options market trading days and hours."""
        params: dict[str, Any] = {}
        if month is not None:
            params["month"] = f"{int(month):02d}"
        if year is not None:
            params["year"] = str(int(year))
        return self.request("get_calendar", params=params or None)

    def search_markets(self, query: str, *, indexes: bool = True) -> RequestData:
        """Call `GET /markets/search` by company name/keyword."""
        q = str(query or "").strip()
        if not q:
            raise ContractError("[TRADIER] search_markets requires a non-empty query")
        return self.request(
            "search_markets",
            params={"q": q, "indexes": "true" if indexes else "false"},
            normalize_func=lambda raw, _extra: [
                TradierSymbolData(r, has_been_json_encoded=True).init_data()
                for r in unwrap_tradier_items(raw, outer_key="securities", inner_key="security")
            ],
        )

    def lookup_markets(
        self,
        query: str,
        *,
        exchanges: str | None = None,
        types: str | None = None,
    ) -> RequestData:
        """Call `GET /markets/lookup` by ticker prefix."""
        q = str(query or "").strip()
        if not q:
            raise ContractError("[TRADIER] lookup_markets requires a non-empty query")
        params: dict[str, Any] = {"q": q}
        if exchanges:
            params["exchanges"] = exchanges
        if types:
            params["types"] = types
        return self.request(
            "lookup_markets",
            params=params,
            normalize_func=lambda raw, _extra: [
                TradierSymbolData(r, has_been_json_encoded=True).init_data()
                for r in unwrap_tradier_items(raw, outer_key="securities", inner_key="security")
            ],
        )

    def get_exchange_info(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Query symbol specification via `/markets/quotes` (OCC option) or `/markets/lookup`."""
        del extra_data, kwargs
        sym = str(symbol or "AAPL").strip().upper()
        if is_occ_option_symbol(sym):
            return self.request(
                "get_quotes",
                params={"symbols": sym, "greeks": "true"},
                normalize_func=lambda raw, _extra: [
                    TradierSymbolData(r, has_been_json_encoded=True, asset_type="OPT").init_data()
                    for r in unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
                ],
            )
        return self.lookup_markets(sym)

    # ------------------------------------------------------------------
    # 6. Options Market Data (Option Chains + ORATS Greeks, Expirations, Strikes, Lookup)
    # ------------------------------------------------------------------
    def get_option_chains(
        self,
        symbol: str,
        expiration: str,
        *,
        greeks: bool = True,
    ) -> RequestData:
        """Call `GET /markets/options/chains` returning `[TradierOptionContractData, ...]`."""
        sym = str(symbol or "").strip().upper()
        exp = str(expiration or "").strip()
        if not sym or not exp:
            raise ContractError(
                "[TRADIER] get_option_chains requires symbol and expiration (YYYY-MM-DD)"
            )
        return self.request(
            "get_option_chains",
            params={
                "symbol": sym,
                "expiration": exp,
                "greeks": "true" if greeks else "false",
            },
            normalize_func=lambda raw, _extra: [
                TradierOptionContractData(
                    r,
                    str(r.get("symbol") or ""),
                    "OPT",
                    has_been_json_encoded=True,
                ).init_data()
                for r in extract_tradier_option_chain_rows(raw)
            ],
        )

    def get_option_expirations(
        self,
        symbol: str,
        *,
        include_all_roots: bool = False,
        strikes: bool = False,
        contract_size: bool = True,
        expiration_type: bool = True,
    ) -> RequestData:
        """Call `GET /markets/options/expirations`."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] get_option_expirations requires symbol")
        return self.request(
            "get_option_expirations",
            params={
                "symbol": sym,
                "includeAllRoots": "true" if include_all_roots else "false",
                "strikes": "true" if strikes else "false",
                "contractSize": "true" if contract_size else "false",
                "expirationType": "true" if expiration_type else "false",
            },
        )

    def get_option_strikes(
        self,
        symbol: str,
        expiration: str,
        *,
        include_all_roots: bool = False,
    ) -> RequestData:
        """Call `GET /markets/options/strikes`."""
        sym = str(symbol or "").strip().upper()
        exp = str(expiration or "").strip()
        if not sym or not exp:
            raise ContractError("[TRADIER] get_option_strikes requires symbol and expiration")
        return self.request(
            "get_option_strikes",
            params={
                "symbol": sym,
                "expiration": exp,
                "includeAllRoots": "true" if include_all_roots else "false",
            },
        )

    def lookup_option_symbols(self, underlying: str) -> RequestData:
        """Call `GET /markets/options/lookup` returning active OCC option symbols by root."""
        und = str(underlying or "").strip().upper()
        if not und:
            raise ContractError("[TRADIER] lookup_option_symbols requires underlying symbol")
        return self.request("lookup_option_symbols", params={"underlying": und})

    # ------------------------------------------------------------------
    # 7. Streaming Sessions (Live Production Only; Sandbox Fails Closed!)
    # ------------------------------------------------------------------
    def create_market_stream_session(self) -> RequestData:
        """Call `POST /markets/events/session` (`operation_kind='read'`, live only)."""
        self._endpoint_config.require_streaming_supported()
        return self.request(
            "create_market_session",
            operation_kind="read",
            encoding="form",
        )

    def create_account_stream_session(self) -> RequestData:
        """Call `POST /accounts/events/session` (`operation_kind='read'`, live only)."""
        self._endpoint_config.require_streaming_supported()
        return self.request(
            "create_account_session",
            operation_kind="read",
            encoding="form",
        )

    # ------------------------------------------------------------------
    # 8. Watchlists CRUD
    # ------------------------------------------------------------------
    def get_watchlists(self) -> RequestData:
        return self.request("get_watchlists")

    def get_watchlist(self, watchlist_id: str) -> RequestData:
        wid = str(watchlist_id or "").strip()
        if not wid:
            raise ContractError("[TRADIER] watchlist_id is required")
        return self.request("get_watchlist", path_params={"watchlist_id": wid})

    def create_watchlist(
        self,
        name: str,
        *,
        symbols: str | Sequence[str] | None = None,
    ) -> RequestData:
        nm = str(name or "").strip()
        if not nm:
            raise ContractError("[TRADIER] watchlist name is required")
        body: dict[str, Any] = {"name": nm}
        if symbols:
            body["symbols"] = _join_symbols(symbols)
        return self.request("create_watchlist", body=body, operation_kind="write")

    def update_watchlist(
        self,
        watchlist_id: str,
        name: str,
        *,
        symbols: str | Sequence[str] | None = None,
    ) -> RequestData:
        wid = str(watchlist_id or "").strip()
        nm = str(name or "").strip()
        if not wid or not nm:
            raise ContractError("[TRADIER] watchlist_id and name are required")
        body: dict[str, Any] = {"name": nm}
        if symbols:
            body["symbols"] = _join_symbols(symbols)
        return self.request(
            "update_watchlist",
            path_params={"watchlist_id": wid},
            body=body,
            operation_kind="write",
        )

    def delete_watchlist(self, watchlist_id: str) -> RequestData:
        wid = str(watchlist_id or "").strip()
        if not wid:
            raise ContractError("[TRADIER] watchlist_id is required")
        return self.request(
            "delete_watchlist",
            path_params={"watchlist_id": wid},
            operation_kind="write",
        )

    def add_watchlist_symbols(
        self,
        watchlist_id: str,
        symbols: str | Sequence[str],
    ) -> RequestData:
        wid = str(watchlist_id or "").strip()
        if not wid:
            raise ContractError("[TRADIER] watchlist_id is required")
        return self.request(
            "add_watchlist_symbols",
            path_params={"watchlist_id": wid},
            body={"symbols": _join_symbols(symbols)},
            operation_kind="write",
        )

    def remove_watchlist_symbol(self, watchlist_id: str, symbol: str) -> RequestData:
        wid = str(watchlist_id or "").strip()
        sym = str(symbol or "").strip().upper()
        if not wid or not sym:
            raise ContractError("[TRADIER] watchlist_id and symbol are required")
        return self.request(
            "remove_watchlist_symbol",
            path_params={"watchlist_id": wid, "symbol": sym},
            operation_kind="write",
        )

    # ------------------------------------------------------------------
    # 9. First-Class Asynchronous Endpoint Parity (`AsyncHttpEngine`)
    # ------------------------------------------------------------------
    async def async_get_user_profile(self) -> RequestData:
        """Asynchronously call `GET /user/profile` normalized to `[TradierAccountData]`."""
        return await self.async_request(
            "get_user_profile",
            normalize_func=lambda raw, extra: [
                TradierAccountData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    async def async_get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Async `GET /accounts/{id}/balances` normalized to `[TradierBalanceData]`."""
        del symbol, kwargs
        acct = self._require_account_id(account_id)
        return await self.async_request(
            "get_account_balances",
            path_params={"account_id": acct},
            extra_data={
                "symbol_name": "USD",
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            normalize_func=lambda raw, extra: [
                TradierBalanceData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    account_id=acct,
                ).init_data()
            ],
        )

    async def async_get_account(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Async `GET /accounts/{id}/balances` normalized to `[TradierAccountData]`."""
        del symbol, kwargs
        acct = self._require_account_id(account_id)
        return await self.async_request(
            "get_account_balances",
            path_params={"account_id": acct},
            extra_data={
                "symbol_name": "USD",
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            normalize_func=lambda raw, extra: [
                TradierAccountData(
                    raw,
                    "USD",
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    account_id=acct,
                ).init_data()
            ],
        )

    async def async_get_positions(
        self,
        *,
        account_id: str | None = None,
        symbol: str | None = None,
    ) -> RequestData:
        """Asynchronously call `GET /accounts/{id}/positions`."""
        acct = self._require_account_id(account_id)
        want_sym = str(symbol).strip().upper() if symbol else None

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierPositionData]:
            rows = extract_tradier_position_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            out: list[TradierPositionData] = []
            for r in rows:
                sym = str(r.get("symbol") or "").strip().upper()
                if want_sym and sym != want_sym:
                    continue
                out.append(TradierPositionData(r, sym, at, has_been_json_encoded=True).init_data())
            return out

        return await self.async_request(
            "get_account_positions",
            path_params={"account_id": acct},
            normalize_func=_norm,
        )

    async def async_get_orders(
        self,
        *,
        account_id: str | None = None,
        include_tags: bool = True,
        page: int | None = None,
        filter_status: str | None = None,
    ) -> RequestData:
        """Asynchronously call `GET /accounts/{id}/orders` (`includeTags=true`)."""
        acct = self._require_account_id(account_id)
        params: dict[str, Any] = {"includeTags": "true" if include_tags else "false"}
        if page is not None:
            params["page"] = int(page)
        if filter_status:
            params["filter"] = filter_status

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierOrderData]:
            rows = extract_tradier_order_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            return [
                TradierOrderData(
                    r,
                    str(r.get("option_symbol") or r.get("symbol") or ""),
                    at,
                    has_been_json_encoded=True,
                ).init_data()
                for r in rows
            ]

        return await self.async_request(
            "get_account_orders",
            path_params={"account_id": acct},
            params=params,
            normalize_func=_norm,
        )

    async def async_get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously call `GET /accounts/{id}/orders?includeTags=true` filtering active."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        want_sym = str(symbol).strip().upper() if symbol else None
        active_raw = {
            "open",
            "partially_filled",
            "pending",
            "calculated",
            "held",
            "accepted_for_bidding",
        }

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierOrderData]:
            rows = extract_tradier_order_rows(raw)
            at = str(extra.get("asset_type") or self.asset_type)
            out: list[TradierOrderData] = []
            for r in rows:
                st = str(r.get("status") or "").strip().lower()
                if st not in active_raw:
                    continue
                r_sym = str(r.get("option_symbol") or r.get("symbol") or "").strip().upper()
                if want_sym and want_sym not in {
                    r_sym,
                    str(r.get("symbol") or "").strip().upper(),
                }:
                    continue
                out.append(TradierOrderData(r, r_sym, at, has_been_json_encoded=True).init_data())
            return out

        return await self.async_request(
            "get_account_orders",
            path_params={"account_id": acct},
            params={"includeTags": "true"},
            normalize_func=_norm,
        )

    async def async_query_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        include_tags: bool = True,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously call `GET /accounts/{id}/orders/{order_id}?includeTags=true`."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] async_query_order requires a non-empty order_id")
        sym_str = str(symbol or "").strip().upper()
        return await self.async_request(
            "get_single_order",
            path_params={"account_id": acct, "order_id": oid},
            params={"includeTags": "true" if include_tags else "false"},
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    sym_str,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    async def async_get_quotes(
        self,
        symbols: str | Sequence[str],
        *,
        greeks: bool = False,
        include_lot_size: bool = False,
    ) -> RequestData:
        """Asynchronously call `GET /markets/quotes`."""
        joined = _join_symbols(symbols)
        params: dict[str, Any] = {"symbols": joined}
        if greeks:
            params["greeks"] = "true"
        if include_lot_size:
            params["includeLotSize"] = "true"
        return await self.async_request(
            "get_quotes",
            params=params,
            normalize_func=lambda raw, extra: [
                TradierTickerData(
                    r,
                    str(r.get("symbol") or ""),
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
            ],
        )

    async def async_post_quotes(
        self,
        symbols: str | Sequence[str],
        *,
        greeks: bool = False,
        include_lot_size: bool = False,
    ) -> RequestData:
        """Asynchronously call `POST /markets/quotes` (`operation_kind='read'`)."""
        joined = _join_symbols(symbols)
        body: dict[str, Any] = {"symbols": joined}
        if greeks:
            body["greeks"] = "true"
        if include_lot_size:
            body["includeLotSize"] = "true"
        return await self.async_request(
            "post_quotes",
            body=body,
            operation_kind="read",
            encoding="form",
            normalize_func=lambda raw, extra: [
                TradierTickerData(
                    r,
                    str(r.get("symbol") or ""),
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
                for r in unwrap_tradier_items(raw, outer_key="quotes", inner_key="quote")
            ],
        )

    async def async_get_tick(
        self,
        symbol: Any,
        extra_data: Any = None,
        *,
        greeks: bool = False,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously call `GET /markets/quotes` for a single symbol."""
        del extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] async_get_tick requires a non-empty symbol")
        return await self.async_get_quotes(sym, greeks=greeks)

    async def async_get_depth(
        self,
        symbol: Any,
        count: int = 1,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously call `GET /markets/quotes` normalized to `[TradierOrderBookData]`."""
        del count, extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] async_get_depth requires a non-empty symbol")
        return await self.async_request(
            "get_quotes",
            params={"symbols": sym},
            normalize_func=lambda raw, extra: [
                TradierOrderBookData(
                    raw,
                    sym,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    async def async_get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        *,
        start: str | None = None,
        end: str | None = None,
        session_filter: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously route `1m`/`5m`/`15m` to `timesales` and `1d`/`1w`/`1M` to `history`."""
        del extra_data, kwargs
        sym = str(symbol or "").strip().upper()
        if not sym:
            raise ContractError("[TRADIER] async_get_kline requires a non-empty symbol")
        endpoint_kind, native_interval = resolve_tradier_bar_endpoint(period)
        max_items = max(1, int(count))

        def _norm(raw: Any, extra: dict[str, Any]) -> list[TradierBarData]:
            rows = extract_tradier_bar_rows(raw)
            sliced = rows[-max_items:]
            at = str(extra.get("asset_type") or self.asset_type)
            return [
                TradierBarData(r, sym, at, has_been_json_encoded=True).init_data() for r in sliced
            ]

        if endpoint_kind == "timesales":
            params: dict[str, Any] = {
                "symbol": sym,
                "interval": native_interval,
                "session_filter": session_filter or "all",
            }
            if start:
                params["start"] = start
            if end:
                params["end"] = end
            return await self.async_request("get_timesales", params=params, normalize_func=_norm)

        hist_params: dict[str, Any] = {"symbol": sym, "interval": native_interval}
        if start:
            hist_params["start"] = start
        if end:
            hist_params["end"] = end
        if session_filter:
            hist_params["session_filter"] = session_filter
        return await self.async_request("get_history", params=hist_params, normalize_func=_norm)

    async def async_get_option_chains(
        self,
        symbol: str,
        expiration: str,
        *,
        greeks: bool = True,
    ) -> RequestData:
        """Asynchronously call `GET /markets/options/chains`."""
        sym = str(symbol or "").strip().upper()
        exp = str(expiration or "").strip()
        if not sym or not exp:
            raise ContractError(
                "[TRADIER] async_get_option_chains requires symbol and expiration (YYYY-MM-DD)"
            )
        return await self.async_request(
            "get_option_chains",
            params={
                "symbol": sym,
                "expiration": exp,
                "greeks": "true" if greeks else "false",
            },
            normalize_func=lambda raw, _extra: [
                TradierOptionContractData(
                    r,
                    str(r.get("symbol") or ""),
                    "OPT",
                    has_been_json_encoded=True,
                ).init_data()
                for r in extract_tradier_option_chain_rows(raw)
            ],
        )

    async def async_get_market_clock(self, *, delayed: bool | None = None) -> RequestData:
        """Asynchronously call `GET /markets/clock`."""
        params: dict[str, Any] = {}
        if delayed is not None:
            params["delayed"] = "true" if delayed else "false"
        return await self.async_request("get_clock", params=params or None)

    async def _async_submit_order_form(
        self,
        form_body: dict[str, Any],
        *,
        account_id: str | None = None,
        symbol_name: str = "",
        preview: bool = False,
        client_order_id: str | None = None,
    ) -> RequestData:
        acct = self._require_account_id(account_id)
        body = {k: v for k, v in form_body.items() if v is not None}
        if preview:
            body["preview"] = "true"
        op_kind: OperationKind = "read" if preview else "write"
        ep_key = "preview_order" if preview else "place_order"
        return await self.async_request(
            ep_key,
            path_params={"account_id": acct},
            body=body,
            operation_kind=op_kind,
            encoding="form",
            client_order_id=client_order_id,
            normalize_func=None
            if preview
            else lambda raw, extra: [
                TradierOrderData(
                    raw,
                    symbol_name,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    async def async_place_equity_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: Decimal | int | str,
        order_type: str = "limit",
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Asynchronously place or preview a `class=equity` order."""
        sym = str(symbol or "").strip().upper()
        if not sym or is_occ_option_symbol(sym):
            raise ContractError(f"[TRADIER] Invalid equity symbol {symbol!r}")
        norm_side = str(side or "").strip().lower()
        if norm_side not in {"buy", "buy_to_cover", "sell", "sell_short"}:
            raise ContractError(f"[TRADIER] Invalid equity side {side!r}")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit"}:
            raise ContractError(f"[TRADIER] Invalid equity order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} order requires stop")

        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "equity",
            "symbol": sym,
            "side": norm_side,
            "quantity": _fmt_qty(quantity),
            "type": norm_type,
            "duration": norm_dur,
            "price": px_str,
            "stop": stop_str,
            "tag": valid_tag,
        }
        return await self._async_submit_order_form(
            body,
            account_id=account_id,
            symbol_name=sym,
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    async def async_place_option_order(
        self,
        *,
        option_symbol: str,
        side: str,
        quantity: Decimal | int | str,
        order_type: str = "limit",
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        underlying: str | None = None,
        tag: str | None = None,
        preview: bool = False,
        account_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Asynchronously place or preview a single-leg `class=option` order."""
        parsed = parse_occ_option_symbol(option_symbol)
        und = str(underlying or parsed.underlying).strip().upper()
        norm_side = str(side or "").strip().lower()
        if norm_side not in {"buy_to_open", "buy_to_close", "sell_to_open", "sell_to_close"}:
            raise ContractError(f"[TRADIER] Invalid option side {side!r}")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit"}:
            raise ContractError(f"[TRADIER] Invalid option order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} option order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} option order requires stop")

        valid_tag = derive_tradier_order_tag(client_order_id, explicit_tag=tag)
        body: dict[str, Any] = {
            "class": "option",
            "symbol": und,
            "option_symbol": parsed.occ_symbol,
            "side": norm_side,
            "quantity": _fmt_qty(quantity),
            "type": norm_type,
            "duration": norm_dur,
            "price": px_str,
            "stop": stop_str,
            "tag": valid_tag,
        }
        return await self._async_submit_order_form(
            body,
            account_id=account_id,
            symbol_name=parsed.occ_symbol,
            preview=preview,
            client_order_id=client_order_id or valid_tag,
        )

    async def async_modify_order(
        self,
        order_id: str,
        *,
        order_type: str,
        duration: str = "day",
        price: Decimal | int | str | None = None,
        stop: Decimal | int | str | None = None,
        quantity: Any = None,
        account_id: str | None = None,
        symbol: str = "",
    ) -> RequestData:
        """Asynchronously call `PUT /accounts/{id}/orders/{order_id}` (Change Order)."""
        if quantity is not None:
            raise CapabilityNotSupportedError(
                "[TRADIER] Official Tradier Change Order (PUT /orders/{id}) does not support "
                "modifying quantity; cancel and place a new order instead."
            )
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] async_modify_order requires a non-empty order_id")
        norm_type = str(order_type or "").strip().lower()
        if norm_type not in {"market", "limit", "stop", "stop_limit", "debit", "credit"}:
            raise ContractError(f"[TRADIER] Invalid modify_order type {order_type!r}")
        norm_dur = str(duration or "day").strip().lower()
        if norm_dur not in {"day", "gtc", "pre", "post"}:
            raise ContractError(f"[TRADIER] Invalid modify_order duration {duration!r}")

        px_str = _fmt_price(price)
        stop_str = _fmt_price(stop)
        if norm_type in {"limit", "stop_limit", "debit", "credit"} and px_str is None:
            raise ContractError(f"[TRADIER] {norm_type} modify_order requires price")
        if norm_type in {"stop", "stop_limit"} and stop_str is None:
            raise ContractError(f"[TRADIER] {norm_type} modify_order requires stop")

        body: dict[str, Any] = {
            "type": norm_type,
            "duration": norm_dur,
        }
        if px_str is not None:
            body["price"] = px_str
        if stop_str is not None:
            body["stop"] = stop_str

        return await self.async_request(
            "modify_order",
            path_params={"account_id": acct, "order_id": oid},
            body=body,
            operation_kind="write",
            encoding="form",
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    symbol,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                ).init_data()
            ],
        )

    async def async_cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        *,
        account_id: str | None = None,
        **kwargs: Any,
    ) -> RequestData:
        """Asynchronously call `DELETE /accounts/{id}/orders/{order_id}`."""
        del extra_data, kwargs
        acct = self._require_account_id(account_id)
        oid = str(order_id or "").strip()
        if not oid:
            raise ContractError("[TRADIER] async_cancel_order requires a non-empty order_id")
        sym_str = str(symbol or "").strip().upper()
        return await self.async_request(
            "cancel_order",
            path_params={"account_id": acct, "order_id": oid},
            operation_kind="write",
            normalize_func=lambda raw, extra: [
                TradierOrderData(
                    raw,
                    sym_str,
                    str(extra.get("asset_type") or self.asset_type),
                    has_been_json_encoded=True,
                    is_cancel_ack=True,
                ).init_data()
            ],
        )
