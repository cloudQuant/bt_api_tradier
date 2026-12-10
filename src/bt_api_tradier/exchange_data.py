"""Exchange metadata and official 38-endpoint REST/WS catalog for Tradier Brokerage API v1."""

from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_tradier.environment import (
    LIVE_ACCOUNT_WS_URL,
    LIVE_MARKET_WS_URL,
    LIVE_REST_BASE_URL,
    SANDBOX_REST_BASE_URL,
    TradierEndpointConfig,
    normalize_and_validate_tradier_path,
    resolve_tradier_endpoints,
    validate_tradier_path_segment,
)

__all__ = [
    "LIVE_ACCOUNT_WS_URL",
    "LIVE_MARKET_WS_URL",
    "LIVE_REST_BASE_URL",
    "SANDBOX_REST_BASE_URL",
    "TRADIER_REST_PATHS",
    "TradierExchangeData",
    "TradierExchangeDataOption",
    "TradierExchangeDataStock",
]

TRADIER_REST_PATHS: dict[str, tuple[str, str]] = {
    # 1. OAuth & User
    "oauth_authorize": ("GET", "/oauth/authorize"),
    "oauth_access_token": ("POST", "/oauth/accesstoken"),
    "oauth_refresh_token": ("POST", "/oauth/refreshtoken"),
    "get_user_profile": ("GET", "/user/profile"),
    # 2. Accounts & Portfolio
    "get_account_balances": ("GET", "/accounts/{account_id}/balances"),
    "get_historical_balances": ("GET", "/accounts/{account_id}/historical-balances"),
    "get_account_positions": ("GET", "/accounts/{account_id}/positions"),
    "get_account_history": ("GET", "/accounts/{account_id}/history"),
    "get_account_gainloss": ("GET", "/accounts/{account_id}/gainloss"),
    "get_account_orders": ("GET", "/accounts/{account_id}/orders"),
    "get_single_order": ("GET", "/accounts/{account_id}/orders/{order_id}"),
    # 3. Position Groups
    "get_position_groups": ("GET", "/accounts/{account_id}/position-groups"),
    "create_position_group": ("POST", "/accounts/{account_id}/position-groups"),
    "update_position_group": ("PUT", "/accounts/{account_id}/position-groups/{group_id}"),
    "delete_position_group": ("DELETE", "/accounts/{account_id}/position-groups/{group_id}"),
    # 4. Trading (Equity, Option, Multileg, Combo, OTO, OCO, OTOCO, Preview, Change, Cancel)
    "place_order": ("POST", "/accounts/{account_id}/orders"),
    "preview_order": ("POST", "/accounts/{account_id}/orders"),
    "modify_order": ("PUT", "/accounts/{account_id}/orders/{order_id}"),
    "cancel_order": ("DELETE", "/accounts/{account_id}/orders/{order_id}"),
    # 5. Market Data
    "get_quotes": ("GET", "/markets/quotes"),
    "post_quotes": ("POST", "/markets/quotes"),
    "get_history": ("GET", "/markets/history"),
    "get_timesales": ("GET", "/markets/timesales"),
    "get_etb": ("GET", "/markets/etb"),
    "get_clock": ("GET", "/markets/clock"),
    "get_calendar": ("GET", "/markets/calendar"),
    "search_markets": ("GET", "/markets/search"),
    "lookup_markets": ("GET", "/markets/lookup"),
    # 6. Options Market Data (Chains with ORATS Greeks, Expirations, Strikes, Lookup)
    "get_option_chains": ("GET", "/markets/options/chains"),
    "get_option_expirations": ("GET", "/markets/options/expirations"),
    "get_option_strikes": ("GET", "/markets/options/strikes"),
    "lookup_option_symbols": ("GET", "/markets/options/lookup"),
    # 7. Streaming Session Creation (Production Live Only)
    "create_market_session": ("POST", "/markets/events/session"),
    "create_account_session": ("POST", "/markets/events/session"),  # overridden below
    # 8. Watchlists
    "get_watchlists": ("GET", "/watchlists"),
    "create_watchlist": ("POST", "/watchlists"),
    "get_watchlist": ("GET", "/watchlists/{watchlist_id}"),
    "update_watchlist": ("PUT", "/watchlists/{watchlist_id}"),
    "delete_watchlist": ("DELETE", "/watchlists/{watchlist_id}"),
    "add_watchlist_symbols": ("POST", "/watchlists/{watchlist_id}/symbols"),
    "remove_watchlist_symbol": ("DELETE", "/watchlists/{watchlist_id}/symbols/{symbol}"),
}
TRADIER_REST_PATHS["create_account_session"] = ("POST", "/accounts/events/session")


class TradierExchangeData(ExchangeData):
    """Environment-aware Tradier Brokerage API v1 `ExchangeData` descriptor."""

    def __init__(
        self,
        asset_type: str = "STK",
        *,
        environment: str | None = None,
        paper: bool | None = None,
        custom_rest_url: str | None = None,
    ) -> None:
        super().__init__()
        self.exchange_name = f"TRADIER___{asset_type.strip().upper()}"
        self.asset_type = asset_type.strip().upper()
        self.endpoint_config: TradierEndpointConfig = resolve_tradier_endpoints(
            environment,
            paper=paper,
            custom_rest_url=custom_rest_url,
        )
        self.environment = self.endpoint_config.environment
        self.rest_url = self.endpoint_config.rest_base_url
        self.wss_url = self.endpoint_config.market_ws_url or ""
        self.acct_wss_url = self.endpoint_config.account_ws_url or ""
        self.stream_http_url = self.endpoint_config.stream_http_base_url or ""
        self.rate_limit_per_min = self.endpoint_config.rate_limit_per_min
        self.streaming_supported = self.endpoint_config.streaming_supported
        self.rest_paths: dict[str, str] = {k: v[1] for k, v in TRADIER_REST_PATHS.items()}
        self.rest_methods: dict[str, str] = {k: v[0] for k, v in TRADIER_REST_PATHS.items()}
        self.kline_periods: dict[str, str] = {
            "1m": "1min",
            "5m": "5min",
            "15m": "15min",
            "1d": "daily",
            "1w": "weekly",
            "1M": "monthly",
        }
        self.reverse_kline_periods: dict[str, str] = {v: k for k, v in self.kline_periods.items()}
        self.legal_currency = ["USD"]

    def get_symbol(self, symbol: str) -> str:
        return str(symbol or "").strip().upper()

    def get_period(self, key: str) -> str:
        return self.kline_periods.get(key, key)

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_method(self, key: str) -> str:
        return self.rest_methods.get(key, "GET")

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        safe_params = {
            k: validate_tradier_path_segment(v, label=k) for k, v in params.items()
        }
        raw_path = self.get_rest_path(key).format(**safe_params)
        norm_path, _ = normalize_and_validate_tradier_path(raw_path)
        method = self.get_rest_method(key)
        return method, f"{self.rest_url}{norm_path}"


class TradierExchangeDataStock(TradierExchangeData):
    """`ExchangeData` for `TRADIER___STK` (US Equities & ETFs)."""

    def __init__(
        self,
        *,
        environment: str | None = "sandbox",
        paper: bool | None = None,
        custom_rest_url: str | None = None,
    ) -> None:
        super().__init__(
            asset_type="STK",
            environment=environment,
            paper=paper,
            custom_rest_url=custom_rest_url,
        )


class TradierExchangeDataOption(TradierExchangeData):
    """`ExchangeData` for `TRADIER___OPT` (US Listed Options)."""

    def __init__(
        self,
        *,
        environment: str | None = "sandbox",
        paper: bool | None = None,
        custom_rest_url: str | None = None,
    ) -> None:
        super().__init__(
            asset_type="OPT",
            environment=environment,
            paper=paper,
            custom_rest_url=custom_rest_url,
        )
