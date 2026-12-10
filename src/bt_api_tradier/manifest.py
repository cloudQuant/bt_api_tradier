"""Single `VenuePluginManifest` entry point for `bt_api_tradier` under `bt_api.providers`.

Grounded 1-to-1 in official Tradier Brokerage API v1 documentation (`https://docs.tradier.com/`):
- Two first-class routes:
  1. `TRADIER___STK` (`market_type="STK"`, US Equities & ETFs, `shares`, `multiplier=1`)
  2. `TRADIER___OPT` (`market_type="OPT"`, US Listed Options / OPRA, `contracts`, `multiplier=100`,
     compact OCC symbol canonical & native e.g. `AAPL261218C00200000`, ORATS Greeks)
- Strict environment isolation:
  - Production (`environment="live"`): `https://api.tradier.com/v1` (120 req/min) +
    Market/Account WebSockets (`wss://ws.tradier.com/v1/markets/events`,
    `wss://ws.tradier.com/v1/accounts/events`).
  - Sandbox (`environment="sandbox"`): `https://sandbox.tradier.com/v1` (60 req/min, 15-min delayed
    data, separate sandbox Bearer token & paper `account_id`; streaming explicitly unavailable per
    official Tradier FAQ).
- Honest capability matrix:
  - Declared: `market_stream`, `kline_history`, `account_snapshot`, `positions_snapshot`,
    `orders_snapshot`, `place_order`, `cancel_order`, `amend_order` (`amend_atomic` via
    `PUT /accounts/{id}/orders/{order_id}` for `price`/`stop`/`type`/`duration`; `quantity`
    modification deterministically rejected per official Change Order specification).
  - Intentionally EXCLUDED: `cancel_all` (Tradier provides no bulk cancel REST endpoint;
    `BtApi.cancel_all_orders` falls back to cancelling verified open orders individually).
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
    TradingCalendarPort,
)

__all__ = ["build_manifest"]

_DECLARED_CAPABILITIES: frozenset[str] = frozenset(
    {
        "market_stream",
        "kline_history",
        "account_snapshot",
        "positions_snapshot",
        "orders_snapshot",
        "place_order",
        "cancel_order",
        "amend_order",
    }
)


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for Tradier (`TRADIER___STK` & `TRADIER___OPT`)."""
    stk_route = RouteDescriptor(
        route_key="TRADIER___STK",
        market_type="STK",
        feed_ref="bt_api_tradier.feeds.stock:TradierRequestDataStock",
        exchange_data_ref="bt_api_tradier.exchange_data:TradierExchangeDataStock",
        market_stream_ref="bt_api_tradier.typed_ports:create_tradier_stk_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_tradier.typed_ports:create_tradier_stk_symbol_codec",
        normalization_spec_ref=(
            "bt_api_tradier.normalization:build_tradier_stk_normalization_spec"
        ),
        quantity_unit_validator_ref=(
            "bt_api_tradier.normalization:validate_tradier_stk_quantity_unit"
        ),
        instrument_rules_mapper_ref=(
            "bt_api_tradier.instrument_rules:project_tradier_stk_instrument_rules"
        ),
        direct_write_provider_ref=(
            "bt_api_tradier.direct_write_provider:create_tradier_stk_direct_write_provider"
        ),
        route_driver_ref="bt_api_tradier.live_route_driver:create_tradier_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=_DECLARED_CAPABILITIES,
        typed_ports={
            SymbolCodecPort: "bt_api_tradier.typed_ports:create_tradier_stk_symbol_codec",
            MarketStreamPort: "bt_api_tradier.typed_ports:create_tradier_stk_market_stream_port",
            AccountSessionPort: "bt_api_tradier.typed_ports:create_tradier_account_session_port",
            MarketSessionProviderPort: (
                "bt_api_tradier.typed_ports:create_tradier_market_session_port"
            ),
            ExecutionIdentityAssurancePort: (
                "bt_api_tradier.typed_ports:create_tradier_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_tradier.typed_ports:create_tradier_order_position_evidence_port"
            ),
            TradingCalendarPort: (
                "bt_api_tradier.typed_ports:create_tradier_trading_calendar_port"
            ),
        },
    )

    opt_route = RouteDescriptor(
        route_key="TRADIER___OPT",
        market_type="OPT",
        feed_ref="bt_api_tradier.feeds.option:TradierRequestDataOption",
        exchange_data_ref="bt_api_tradier.exchange_data:TradierExchangeDataOption",
        market_stream_ref="bt_api_tradier.typed_ports:create_tradier_opt_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_tradier.typed_ports:create_tradier_opt_symbol_codec",
        normalization_spec_ref=(
            "bt_api_tradier.normalization:build_tradier_opt_normalization_spec"
        ),
        quantity_unit_validator_ref=(
            "bt_api_tradier.normalization:validate_tradier_opt_quantity_unit"
        ),
        instrument_rules_mapper_ref=(
            "bt_api_tradier.instrument_rules:project_tradier_opt_instrument_rules"
        ),
        direct_write_provider_ref=(
            "bt_api_tradier.direct_write_provider:create_tradier_opt_direct_write_provider"
        ),
        route_driver_ref="bt_api_tradier.live_route_driver:create_tradier_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=_DECLARED_CAPABILITIES,
        typed_ports={
            SymbolCodecPort: "bt_api_tradier.typed_ports:create_tradier_opt_symbol_codec",
            MarketStreamPort: "bt_api_tradier.typed_ports:create_tradier_opt_market_stream_port",
            AccountSessionPort: "bt_api_tradier.typed_ports:create_tradier_account_session_port",
            MarketSessionProviderPort: (
                "bt_api_tradier.typed_ports:create_tradier_market_session_port"
            ),
            ExecutionIdentityAssurancePort: (
                "bt_api_tradier.typed_ports:create_tradier_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_tradier.typed_ports:create_tradier_order_position_evidence_port"
            ),
            TradingCalendarPort: (
                "bt_api_tradier.typed_ports:create_tradier_trading_calendar_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="TRADIER",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "access_token",
            "account_id",
            "refresh_token",
            "client_id",
            "client_secret",
        ),
        error_translator_ref="bt_api_tradier.errors:TradierErrorTranslator",
        routes={
            "TRADIER___STK": stk_route,
            "TRADIER___OPT": opt_route,
        },
    )
