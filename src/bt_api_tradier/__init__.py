"""Tradier Brokerage API v1 L1 provider package (`TRADIER___STK` & `TRADIER___OPT`)."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from bt_api_tradier.auth import TradierBearerSigner, extract_tradier_credentials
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
    )
    from bt_api_tradier.direct_write_provider import (
        TradierDirectWriteProvider,
        create_tradier_direct_write_provider,
        create_tradier_opt_direct_write_provider,
        create_tradier_stk_direct_write_provider,
    )
    from bt_api_tradier.environment import (
        LIVE_ACCOUNT_WS_URL,
        LIVE_MARKET_WS_URL,
        LIVE_REST_BASE_URL,
        SANDBOX_REST_BASE_URL,
        TradierEndpointConfig,
        TradierEnvironment,
        parse_tradier_environment,
        resolve_tradier_endpoints,
    )
    from bt_api_tradier.errors import TradierErrorTranslator, classify_tradier_error
    from bt_api_tradier.exchange_data import (
        TradierExchangeData,
        TradierExchangeDataOption,
        TradierExchangeDataStock,
    )
    from bt_api_tradier.feeds import (
        TradierRequestData,
        TradierRequestDataOption,
        TradierRequestDataStock,
    )
    from bt_api_tradier.live_route_driver import (
        TradierLiveRouteDriver,
        create_tradier_live_route_driver,
    )
    from bt_api_tradier.manifest import build_manifest
    from bt_api_tradier.symbol_codec import (
        TradierSymbolCodec,
        format_occ_option_symbol,
        is_occ_option_symbol,
        parse_occ_option_symbol,
    )
    from bt_api_tradier.typed_ports import (
        TradierAccountSessionAdapter,
        TradierExecutionIdentityAssuranceAdapter,
        TradierMarketSessionAdapter,
        TradierOrderPositionEvidenceAdapter,
        TradierTradingCalendarAdapter,
    )
    from bt_api_tradier.websocket import TradierAccountStream, TradierMarketStream

__version__ = "1.0.0"

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "LIVE_ACCOUNT_WS_URL": ("bt_api_tradier.environment", "LIVE_ACCOUNT_WS_URL"),
    "LIVE_MARKET_WS_URL": ("bt_api_tradier.environment", "LIVE_MARKET_WS_URL"),
    "LIVE_REST_BASE_URL": ("bt_api_tradier.environment", "LIVE_REST_BASE_URL"),
    "SANDBOX_REST_BASE_URL": ("bt_api_tradier.environment", "SANDBOX_REST_BASE_URL"),
    "TradierAccountData": ("bt_api_tradier.containers", "TradierAccountData"),
    "TradierAccountSessionAdapter": (
        "bt_api_tradier.typed_ports",
        "TradierAccountSessionAdapter",
    ),
    "TradierAccountStream": ("bt_api_tradier.websocket", "TradierAccountStream"),
    "TradierBalanceData": ("bt_api_tradier.containers", "TradierBalanceData"),
    "TradierBarData": ("bt_api_tradier.containers", "TradierBarData"),
    "TradierBearerSigner": ("bt_api_tradier.auth", "TradierBearerSigner"),
    "TradierDirectWriteProvider": (
        "bt_api_tradier.direct_write_provider",
        "TradierDirectWriteProvider",
    ),
    "TradierEndpointConfig": ("bt_api_tradier.environment", "TradierEndpointConfig"),
    "TradierEnvironment": ("bt_api_tradier.environment", "TradierEnvironment"),
    "TradierErrorTranslator": ("bt_api_tradier.errors", "TradierErrorTranslator"),
    "TradierExchangeData": ("bt_api_tradier.exchange_data", "TradierExchangeData"),
    "TradierExchangeDataOption": ("bt_api_tradier.exchange_data", "TradierExchangeDataOption"),
    "TradierExchangeDataStock": ("bt_api_tradier.exchange_data", "TradierExchangeDataStock"),
    "TradierExecutionIdentityAssuranceAdapter": (
        "bt_api_tradier.typed_ports",
        "TradierExecutionIdentityAssuranceAdapter",
    ),
    "TradierLiveRouteDriver": ("bt_api_tradier.live_route_driver", "TradierLiveRouteDriver"),
    "TradierMarketSessionAdapter": (
        "bt_api_tradier.typed_ports",
        "TradierMarketSessionAdapter",
    ),
    "TradierMarketStream": ("bt_api_tradier.websocket", "TradierMarketStream"),
    "TradierOptionContractData": ("bt_api_tradier.containers", "TradierOptionContractData"),
    "TradierOrderBookData": ("bt_api_tradier.containers", "TradierOrderBookData"),
    "TradierOrderData": ("bt_api_tradier.containers", "TradierOrderData"),
    "TradierOrderPositionEvidenceAdapter": (
        "bt_api_tradier.typed_ports",
        "TradierOrderPositionEvidenceAdapter",
    ),
    "TradierPositionData": ("bt_api_tradier.containers", "TradierPositionData"),
    "TradierRequestData": ("bt_api_tradier.feeds", "TradierRequestData"),
    "TradierRequestDataOption": ("bt_api_tradier.feeds", "TradierRequestDataOption"),
    "TradierRequestDataStock": ("bt_api_tradier.feeds", "TradierRequestDataStock"),
    "TradierSymbolCodec": ("bt_api_tradier.symbol_codec", "TradierSymbolCodec"),
    "TradierSymbolData": ("bt_api_tradier.containers", "TradierSymbolData"),
    "TradierTickerData": ("bt_api_tradier.containers", "TradierTickerData"),
    "TradierTradeData": ("bt_api_tradier.containers", "TradierTradeData"),
    "TradierTradingCalendarAdapter": (
        "bt_api_tradier.typed_ports",
        "TradierTradingCalendarAdapter",
    ),
    "build_manifest": ("bt_api_tradier.manifest", "build_manifest"),
    "classify_tradier_error": ("bt_api_tradier.errors", "classify_tradier_error"),
    "create_tradier_direct_write_provider": (
        "bt_api_tradier.direct_write_provider",
        "create_tradier_direct_write_provider",
    ),
    "create_tradier_live_route_driver": (
        "bt_api_tradier.live_route_driver",
        "create_tradier_live_route_driver",
    ),
    "create_tradier_opt_direct_write_provider": (
        "bt_api_tradier.direct_write_provider",
        "create_tradier_opt_direct_write_provider",
    ),
    "create_tradier_stk_direct_write_provider": (
        "bt_api_tradier.direct_write_provider",
        "create_tradier_stk_direct_write_provider",
    ),
    "extract_tradier_credentials": ("bt_api_tradier.auth", "extract_tradier_credentials"),
    "format_occ_option_symbol": ("bt_api_tradier.symbol_codec", "format_occ_option_symbol"),
    "is_occ_option_symbol": ("bt_api_tradier.symbol_codec", "is_occ_option_symbol"),
    "parse_occ_option_symbol": ("bt_api_tradier.symbol_codec", "parse_occ_option_symbol"),
    "parse_tradier_environment": ("bt_api_tradier.environment", "parse_tradier_environment"),
    "resolve_tradier_endpoints": ("bt_api_tradier.environment", "resolve_tradier_endpoints"),
}

__all__ = [
    "LIVE_ACCOUNT_WS_URL",
    "LIVE_MARKET_WS_URL",
    "LIVE_REST_BASE_URL",
    "SANDBOX_REST_BASE_URL",
    "TradierAccountData",
    "TradierAccountSessionAdapter",
    "TradierAccountStream",
    "TradierBalanceData",
    "TradierBarData",
    "TradierBearerSigner",
    "TradierDirectWriteProvider",
    "TradierEndpointConfig",
    "TradierEnvironment",
    "TradierErrorTranslator",
    "TradierExchangeData",
    "TradierExchangeDataOption",
    "TradierExchangeDataStock",
    "TradierExecutionIdentityAssuranceAdapter",
    "TradierLiveRouteDriver",
    "TradierMarketSessionAdapter",
    "TradierMarketStream",
    "TradierOptionContractData",
    "TradierOrderBookData",
    "TradierOrderData",
    "TradierOrderPositionEvidenceAdapter",
    "TradierPositionData",
    "TradierRequestData",
    "TradierRequestDataOption",
    "TradierRequestDataStock",
    "TradierSymbolCodec",
    "TradierSymbolData",
    "TradierTickerData",
    "TradierTradeData",
    "TradierTradingCalendarAdapter",
    "__version__",
    "build_manifest",
    "classify_tradier_error",
    "create_tradier_direct_write_provider",
    "create_tradier_live_route_driver",
    "create_tradier_opt_direct_write_provider",
    "create_tradier_stk_direct_write_provider",
    "extract_tradier_credentials",
    "format_occ_option_symbol",
    "is_occ_option_symbol",
    "parse_occ_option_symbol",
    "parse_tradier_environment",
    "resolve_tradier_endpoints",
]


def __getattr__(name: str) -> Any:
    target = _EXPORT_MAP.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = importlib.import_module(module_name)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
