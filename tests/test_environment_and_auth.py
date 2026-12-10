"""Unit tests for Tradier sandbox vs live domain isolation, OAuth Bearer auth, and OCC codecs."""

from __future__ import annotations

from decimal import Decimal

import pytest
from bt_api_base.contracts.errors import (
    AmbiguousInstrumentError,
    CapabilityNotSupportedError,
    ContractError,
)

from bt_api_tradier.auth import (
    TradierBearerSigner,
    build_oauth_basic_headers,
    extract_tradier_credentials,
)
from bt_api_tradier.environment import (
    LIVE_ACCOUNT_WS_URL,
    LIVE_MARKET_WS_URL,
    LIVE_RATE_LIMIT_PER_MIN,
    LIVE_REST_BASE_URL,
    SANDBOX_RATE_LIMIT_PER_MIN,
    SANDBOX_REST_BASE_URL,
    parse_tradier_environment,
    resolve_tradier_endpoints,
)
from bt_api_tradier.errors import redact_tradier_sensitive_data
from bt_api_tradier.symbol_codec import (
    TradierSymbolCodec,
    format_occ_option_symbol,
    parse_occ_option_symbol,
)


def test_sandbox_vs_live_endpoint_and_streaming_isolation() -> None:
    sandbox_cfg = resolve_tradier_endpoints("sandbox")
    assert sandbox_cfg.environment == "sandbox"
    assert sandbox_cfg.rest_base_url == SANDBOX_REST_BASE_URL == "https://sandbox.tradier.com/v1"
    assert sandbox_cfg.rate_limit_per_min == SANDBOX_RATE_LIMIT_PER_MIN == 60
    assert sandbox_cfg.streaming_supported is False
    assert sandbox_cfg.delayed_market_data is True
    assert sandbox_cfg.market_ws_url is None
    assert sandbox_cfg.account_ws_url is None
    with pytest.raises(CapabilityNotSupportedError, match="Streaming is not supported"):
        sandbox_cfg.require_streaming_supported()

    live_cfg = resolve_tradier_endpoints("live")
    assert live_cfg.environment == "live"
    assert live_cfg.rest_base_url == LIVE_REST_BASE_URL == "https://api.tradier.com/v1"
    assert live_cfg.rate_limit_per_min == LIVE_RATE_LIMIT_PER_MIN == 120
    assert live_cfg.streaming_supported is True
    assert live_cfg.delayed_market_data is False
    assert live_cfg.market_ws_url == LIVE_MARKET_WS_URL
    assert live_cfg.account_ws_url == LIVE_ACCOUNT_WS_URL

    # Cross-environment URL leakage MUST fail closed!
    with pytest.raises(ContractError, match="forbids production Tradier host"):
        resolve_tradier_endpoints("sandbox", custom_rest_url="https://api.tradier.com/v1")

    with pytest.raises(ContractError, match="refuses sandbox REST host"):
        resolve_tradier_endpoints("live", custom_rest_url="https://sandbox.tradier.com/v1")

    with pytest.raises(CapabilityNotSupportedError, match="Custom WebSocket URLs are forbidden"):
        resolve_tradier_endpoints(
            "sandbox", custom_market_ws_url="wss://ws.tradier.com/v1/markets/events"
        )

    # Conflicting `paper` boolean vs `environment` fails closed
    with pytest.raises(ContractError, match="Conflicting configuration"):
        parse_tradier_environment("live", paper=True)
    with pytest.raises(ContractError, match="Conflicting configuration"):
        parse_tradier_environment("sandbox", paper=False)


def test_sandbox_and_live_env_credentials_never_cross_contaminate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TRADIER_SANDBOX_ACCESS_TOKEN", "sbx-secret-tok-111")
    monkeypatch.setenv("TRADIER_SANDBOX_ACCOUNT_ID", "VA00001111")
    monkeypatch.setenv("TRADIER_ACCESS_TOKEN", "live-secret-tok-999")
    monkeypatch.setenv("TRADIER_ACCOUNT_ID", "6YA99999")

    # Sandbox env fallback ONLY reads TRADIER_SANDBOX_*, never live TRADIER_ACCESS_TOKEN!
    sbx_binding = extract_tradier_credentials(
        {}, environment="sandbox", allow_env_fallback=True
    )
    assert sbx_binding.extra_secrets["access_token"] == "sbx-secret-tok-111"
    assert sbx_binding.public_metadata["account_id"] == "VA00001111"

    # If sandbox env vars are absent, sandbox MUST NOT fall back to live TRADIER_ACCESS_TOKEN!
    monkeypatch.delenv("TRADIER_SANDBOX_ACCESS_TOKEN")
    monkeypatch.delenv("TRADIER_SANDBOX_ACCOUNT_ID")
    sbx_empty = extract_tradier_credentials({}, environment="sandbox", allow_env_fallback=True)
    assert "access_token" not in sbx_empty.extra_secrets
    assert "account_id" not in sbx_empty.public_metadata

    # Live env fallback reads TRADIER_ACCESS_TOKEN & TRADIER_ACCOUNT_ID
    live_binding = extract_tradier_credentials({}, environment="live", allow_env_fallback=True)
    assert live_binding.extra_secrets["access_token"] == "live-secret-tok-999"
    assert live_binding.public_metadata["account_id"] == "6YA99999"


def test_bearer_signer_oauth_basic_headers_and_redaction() -> None:
    kwargs = {
        "access_token": "Bearer my-super-secret-bearer-token",
        "account_id": "VA00001234",
        "client_id": "cid-1",
        "client_secret": "csec-secret-2",
    }
    binding = extract_tradier_credentials(kwargs, environment="sandbox")
    assert "access_token" not in kwargs
    assert "client_secret" not in kwargs

    signer = TradierBearerSigner()
    signed = signer.sign(
        method="GET",
        path="/user/profile",
        canonical_query="",
        body_bytes=b"",
        binding=binding,
    )
    assert signed.headers["Authorization"] == "Bearer my-super-secret-bearer-token"
    assert signed.headers["Accept"] == "application/json"

    basic = build_oauth_basic_headers(client_id="cid-1", client_secret="csec-secret-2")
    assert basic["Authorization"].startswith("Basic ")

    leaked = (
        "Failed with Authorization: Bearer my-super-secret-bearer-token and secret csec-secret-2"
    )
    redacted = redact_tradier_sensitive_data(leaked, binding)
    assert "my-super-secret-bearer-token" not in redacted
    assert "csec-secret-2" not in redacted


def test_stk_and_opt_occ_symbol_codecs() -> None:
    stk_codec = TradierSymbolCodec("STK")
    assert stk_codec.to_canonical_symbol("aapl") == "AAPL"
    assert stk_codec.to_canonical_symbol("BRK/B") == "BRK.B"
    assert stk_codec.to_native_symbol("BRK.B") == "BRK.B"

    # Equity codec strictly rejects OCC option symbols so options are never misrouted as equities!
    with pytest.raises(AmbiguousInstrumentError):
        stk_codec.to_canonical_symbol("AAPL261218C00200000")

    opt_codec = TradierSymbolCodec("OPT")
    occ = format_occ_option_symbol("AAPL", "2026-12-18", "C", Decimal("200"))
    assert occ == "AAPL261218C00200000"
    assert opt_codec.to_canonical_symbol("AAPL  261218C00200000") == "AAPL261218C00200000"
    assert opt_codec.to_canonical_symbol("AAPL-2026-12-18-200-C") == "AAPL261218C00200000"

    parsed = parse_occ_option_symbol("SPY260220P00657500")
    assert parsed.underlying == "SPY"
    assert parsed.expiry == "2026-02-20"
    assert parsed.option_right == "P"
    assert parsed.strike == Decimal("657.5")

    inst_id = opt_codec.to_instrument_id("SPY260220P00657500")
    assert inst_id.market_type == "OPT"
    assert inst_id.base_ccy == "SPY"
    assert inst_id.expiry == "2026-02-20"
    assert inst_id.option_right == "P"
    assert inst_id.strike == Decimal("657.5")

    with pytest.raises(AmbiguousInstrumentError):
        opt_codec.to_canonical_symbol("AAPL")
