"""Official Tradier Brokerage API v1 environment isolation (`live`, `sandbox`, `paper`).

Official Tradier endpoints & environment rules (`https://docs.tradier.com/`):
- Production REST: `https://api.tradier.com/v1` (120 requests/min).
- Sandbox (Paper Trading) REST: `https://sandbox.tradier.com/v1` (60 requests/min, 15-min delayed
  market data, separate paper `account_id` and separate sandbox Bearer token).
- Production HTTP Stream: `https://stream.tradier.com/v1` (`/markets/events`, `/accounts/events`).
- Production Market WebSocket: `wss://ws.tradier.com/v1/markets/events`.
- Production Account WebSocket: `wss://ws.tradier.com/v1/accounts/events`.
- Official Sandbox Streaming Rule (`https://docs.tradier.com/brokerage-api/overview/faq`):
  "Can I access streaming in the paper trading environment? Presently, we do not offer a delayed
  streaming endpoint for paper trading."
  Therefore `sandbox` and `paper` strictly report `streaming_supported=False` and refuse WebSocket
  or HTTP streaming connections rather than silently connecting to production streams.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import parse_qsl, urlparse

from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError

_ASCII_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e|2f|5c|00|0d|0a)", re.IGNORECASE)

TradierEnvironment = Literal["live", "sandbox", "paper"]

LIVE_REST_BASE_URL = "https://api.tradier.com/v1"
SANDBOX_REST_BASE_URL = "https://sandbox.tradier.com/v1"
PAPER_MOCK_REST_BASE_URL = "https://mock.tradier.local/v1"

LIVE_STREAM_HTTP_BASE_URL = "https://stream.tradier.com/v1"
LIVE_MARKET_WS_URL = "wss://ws.tradier.com/v1/markets/events"
LIVE_ACCOUNT_WS_URL = "wss://ws.tradier.com/v1/accounts/events"

LIVE_RATE_LIMIT_PER_MIN = 120
SANDBOX_RATE_LIMIT_PER_MIN = 60

_LIVE_HOSTS: frozenset[str] = frozenset(
    {
        "api.tradier.com",
        "stream.tradier.com",
        "ws.tradier.com",
    }
)
_SANDBOX_HOSTS: frozenset[str] = frozenset(
    {
        "sandbox.tradier.com",
    }
)
_LOCAL_MOCK_HOSTS: frozenset[str] = frozenset(
    {
        "mock.tradier.local",
        "localhost",
        "127.0.0.1",
    }
)

__all__ = [
    "LIVE_ACCOUNT_WS_URL",
    "LIVE_MARKET_WS_URL",
    "LIVE_RATE_LIMIT_PER_MIN",
    "LIVE_REST_BASE_URL",
    "LIVE_STREAM_HTTP_BASE_URL",
    "PAPER_MOCK_REST_BASE_URL",
    "SANDBOX_RATE_LIMIT_PER_MIN",
    "SANDBOX_REST_BASE_URL",
    "TradierEndpointConfig",
    "TradierEnvironment",
    "normalize_and_validate_tradier_path",
    "parse_tradier_environment",
    "resolve_tradier_endpoints",
    "validate_tradier_headers",
    "validate_tradier_path_segment",
]


@dataclass(frozen=True, slots=True)
class TradierEndpointConfig:
    """Immutable endpoint & rate-limit profile for a verified Tradier environment."""

    environment: TradierEnvironment
    rest_base_url: str
    market_ws_url: str | None
    account_ws_url: str | None
    stream_http_base_url: str | None
    rate_limit_per_min: int
    streaming_supported: bool
    delayed_market_data: bool

    @property
    def is_live(self) -> bool:
        return self.environment == "live"

    @property
    def is_sandbox(self) -> bool:
        return self.environment == "sandbox"

    @property
    def is_local_paper(self) -> bool:
        return self.environment == "paper"

    def require_streaming_supported(self) -> None:
        if not self.streaming_supported:
            raise CapabilityNotSupportedError(
                f"[TRADIER] Streaming is not supported in environment={self.environment!r}; "
                "official Tradier FAQ states paper/sandbox does not offer a streaming endpoint."
            )


def parse_tradier_environment(
    environment: str | None = None,
    *,
    paper: bool | None = None,
) -> TradierEnvironment:
    """Normalize environment aliases and fail closed on conflicting `environment` vs `paper`."""
    norm_env: TradierEnvironment | None = None
    if environment is not None and str(environment).strip():
        raw = str(environment).strip().lower()
        if raw in {"live", "production", "prod"}:
            norm_env = "live"
        elif raw in {"sandbox", "paper_sandbox", "remote_paper", "uat", "testnet"}:
            norm_env = "sandbox"
        elif raw in {"paper", "demo", "local_paper", "simulated", "simulated_local"}:
            norm_env = "paper"
        else:
            raise ContractError(
                f"[TRADIER] Unknown environment {environment!r}; "
                "expected 'live', 'sandbox', or 'paper'"
            )

    if paper is not None:
        if paper is True and norm_env == "live":
            raise ContractError(
                "[TRADIER] Conflicting configuration: "
                "paper=True cannot be combined with environment='live'"
            )
        if paper is False and norm_env in {"sandbox", "paper"}:
            raise ContractError(
                "[TRADIER] Conflicting configuration: "
                f"paper=False cannot be combined with environment={norm_env!r}"
            )
        if norm_env is None:
            return "sandbox" if paper else "live"

    return norm_env if norm_env is not None else "sandbox"


def validate_tradier_path_segment(value: object, *, label: str = "path_param") -> str:
    """Validate a single REST path template parameter against traversal & control characters."""
    if value is None or isinstance(value, bool):
        raise ContractError(f"[TRADIER] Invalid {label}: {value!r}")
    raw = str(value)
    if _ASCII_CTRL_RE.search(raw):
        raise ContractError(f"[TRADIER] {label} contains forbidden control characters")
    cleaned = raw.strip()
    if (
        not cleaned
        or cleaned in {".", ".."}
        or "/" in cleaned
        or "\\" in cleaned
        or "?" in cleaned
        or "#" in cleaned
        or any(ch.isspace() for ch in cleaned)
        or _ENCODED_TRAVERSAL_RE.search(cleaned)
    ):
        raise ContractError(f"[TRADIER] Unsafe or invalid path segment for {label}: {cleaned!r}")
    return cleaned


def normalize_and_validate_tradier_path(raw_path: str) -> tuple[str, dict[str, str]]:
    """Normalize a relative Tradier REST path and extract optional inline `?query` safely."""
    if not isinstance(raw_path, str) or _ASCII_CTRL_RE.search(raw_path):
        raise ContractError("[TRADIER] REST path contains forbidden control characters")
    stripped = raw_path.strip()
    if not stripped:
        raise ContractError("[TRADIER] REST path must be non-empty")
    if (
        "://" in stripped
        or stripped.startswith("//")
        or "\\" in stripped
        or "#" in stripped
        or _ENCODED_TRAVERSAL_RE.search(stripped)
    ):
        raise ContractError(f"[TRADIER] Unsafe REST path rejected: {stripped!r}")

    if "?" in stripped:
        path_part, query_part = stripped.split("?", 1)
        inline_params = {
            k: v for k, v in parse_qsl(query_part, keep_blank_values=True) if k.strip()
        }
    else:
        path_part = stripped
        inline_params = {}

    norm_path = path_part if path_part.startswith("/") else f"/{path_part}"
    if norm_path.startswith("//") or "//" in norm_path:
        raise ContractError(f"[TRADIER] Empty or protocol-relative segment in {stripped!r}")
    segments = norm_path.split("/")[1:]
    if not segments or any(
        seg in {"", ".", ".."} or any(ch.isspace() for ch in seg) for seg in segments
    ):
        raise ContractError(f"[TRADIER] Path traversal or invalid segment in {stripped!r}")
    return norm_path, inline_params


def validate_tradier_headers(headers: Mapping[str, Any] | None) -> dict[str, str]:
    """Validate HTTP request headers against CR/LF/NUL header injection."""
    if not headers:
        return {}
    out: dict[str, str] = {}
    for raw_k, raw_v in headers.items():
        k_str = str(raw_k)
        v_str = str(raw_v)
        if _ASCII_CTRL_RE.search(k_str) or _ASCII_CTRL_RE.search(v_str):
            raise ContractError("[TRADIER] HTTP header contains forbidden control characters")
        k_clean = k_str.strip()
        if not k_clean or any(ch.isspace() or ch == ":" for ch in k_clean):
            raise ContractError(f"[TRADIER] Invalid HTTP header name {k_str!r}")
        out[k_clean] = v_str.strip()
    return out


def _validate_url(url: str, *, expected_schemes: frozenset[str], label: str) -> tuple[str, str]:
    raw = str(url or "")
    if _ASCII_CTRL_RE.search(raw):
        raise ContractError(f"[TRADIER] {label} contains forbidden control characters")
    cleaned = raw.strip().rstrip("/")
    if not cleaned:
        raise ContractError(f"[TRADIER] {label} must be a non-empty URL")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in expected_schemes or not host:
        raise ContractError(
            f"[TRADIER] {label} {url!r} must use scheme in "
            f"{sorted(expected_schemes)} with a valid host"
        )
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ContractError(
            f"[TRADIER] {label} must not embed credentials, query parameters, or fragments"
        )
    if scheme in {"http", "ws"} and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(
            f"[TRADIER] Insecure non-TLS scheme {scheme!r} is forbidden for remote host {host!r}"
        )
    return cleaned, host


def resolve_tradier_endpoints(
    environment: str | None = None,
    *,
    paper: bool | None = None,
    custom_rest_url: str | None = None,
    custom_market_ws_url: str | None = None,
    custom_account_ws_url: str | None = None,
    allow_mock_in_live: bool = False,
) -> TradierEndpointConfig:
    """Resolve and cross-validate Tradier REST & streaming URLs without sandbox/live leakage."""
    env = parse_tradier_environment(environment, paper=paper)

    if env == "live":
        default_rest = LIVE_REST_BASE_URL
    elif env == "sandbox":
        default_rest = SANDBOX_REST_BASE_URL
    else:
        default_rest = SANDBOX_REST_BASE_URL

    rest_url, rest_host = _validate_url(
        custom_rest_url or default_rest,
        expected_schemes=frozenset({"https", "http"}),
        label="rest_base_url",
    )

    if env == "live":
        if rest_host in _SANDBOX_HOSTS:
            raise ContractError(
                f"[TRADIER] environment='live' refuses sandbox REST host {rest_host!r}"
            )
        if rest_host in _LOCAL_MOCK_HOSTS and not allow_mock_in_live:
            raise ContractError(
                f"[TRADIER] environment='live' refuses local mock host {rest_host!r} "
                "without allow_mock_in_live=True"
            )
        mkt_ws, mkt_host = _validate_url(
            custom_market_ws_url or LIVE_MARKET_WS_URL,
            expected_schemes=frozenset({"wss", "ws"}),
            label="market_ws_url",
        )
        acct_ws, acct_host = _validate_url(
            custom_account_ws_url or LIVE_ACCOUNT_WS_URL,
            expected_schemes=frozenset({"wss", "ws"}),
            label="account_ws_url",
        )
        for ws_host in (mkt_host, acct_host):
            if ws_host in _SANDBOX_HOSTS:
                raise ContractError(
                    f"[TRADIER] environment='live' refuses sandbox WS host {ws_host!r}"
                )
        return TradierEndpointConfig(
            environment="live",
            rest_base_url=rest_url,
            market_ws_url=mkt_ws,
            account_ws_url=acct_ws,
            stream_http_base_url=LIVE_STREAM_HTTP_BASE_URL,
            rate_limit_per_min=LIVE_RATE_LIMIT_PER_MIN,
            streaming_supported=True,
            delayed_market_data=False,
        )

    # Sandbox or local paper: strictly forbid any production Tradier hosts!
    if rest_host in _LIVE_HOSTS:
        raise ContractError(
            f"[TRADIER] environment={env!r} strictly forbids production Tradier host {rest_host!r}"
        )
    if custom_market_ws_url or custom_account_ws_url:
        raise CapabilityNotSupportedError(
            f"[TRADIER] Custom WebSocket URLs are forbidden in environment={env!r} because "
            "Tradier sandbox/paper does not support streaming."
        )

    return TradierEndpointConfig(
        environment=env,
        rest_base_url=rest_url,
        market_ws_url=None,
        account_ws_url=None,
        stream_http_base_url=None,
        rate_limit_per_min=SANDBOX_RATE_LIMIT_PER_MIN,
        streaming_supported=False,
        delayed_market_data=True,
    )
