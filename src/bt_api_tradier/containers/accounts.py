"""Frozen-safe Tradier Account, Balance, and User Profile containers."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.accounts.account import AccountData
from bt_api_base.containers.balances.balance import BalanceData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    extract_tradier_balance_metrics,
    snapshot_payload,
    unwrap_tradier_items,
)

__all__ = [
    "TradierAccountData",
    "TradierBalanceData",
    "extract_tradier_profile_accounts",
]


def extract_tradier_profile_accounts(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Extract account rows from `GET /user/profile` (`profile.account` single dict or list)."""
    return unwrap_tradier_items(raw, outer_key="profile", inner_key="account")


class TradierBalanceData(BalanceData):
    """Frozen-safe Tradier USD balance container (`GET /accounts/{account_id}/balances`)."""

    def __init__(
        self,
        balance_info: Any,
        symbol_name: str = "USD",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(balance_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.balance_data: Any = isolated if has_been_json_encoded else None
        self.cash_balance: float | None = None
        self.option_buying_power: float | None = None
        self.stock_buying_power: float | None = None
        self.day_trade_buying_power: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.balance_data = decode_tradier_json(
                self.balance_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_tradier_balance_metrics(self.balance_data)
        self.account_id = self._explicit_account_id or str(metrics["account_number"] or "")
        self.account_type = str(metrics["account_type"] or "margin")
        self.margin = float(metrics["total_equity"])
        self.available_margin = float(metrics["stock_buying_power"])
        self.used_margin = float(metrics["used_margin"])
        self.unrealized_profit = float(metrics["open_pl"])
        self.max_withdraw_amount = float(metrics["cash_available"])
        self.cash_balance = float(metrics["total_cash"])
        self.stock_buying_power = float(metrics["stock_buying_power"])
        self.option_buying_power = float(metrics["option_buying_power"])
        self.day_trade_buying_power = float(metrics["day_trade_buying_power"])
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["cash_balance"] = self.cash_balance
        data["stock_buying_power"] = self.stock_buying_power
        data["option_buying_power"] = self.option_buying_power
        data["day_trade_buying_power"] = self.day_trade_buying_power
        return data


class TradierAccountData(AccountData):
    """Frozen-safe Tradier account summary container (`/balances` & `/user/profile`)."""

    def __init__(
        self,
        account_info: Any,
        symbol_name: str = "USD",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(account_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.account_data: Any = isolated if has_been_json_encoded else None
        self.total_margin: float = 0.0
        self.total_available_margin: float = 0.0
        self.total_used_margin: float = 0.0
        self.total_unrealized_profit: float = 0.0
        self.total_wallet_balance: float = 0.0
        self.option_buying_power: float = 0.0
        self.day_trade_buying_power: float = 0.0
        self.profile_accounts: tuple[dict[str, Any], ...] = ()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.account_data = decode_tradier_json(
                self.account_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        if isinstance(self.account_data, Mapping) and "profile" in self.account_data:
            accts = extract_tradier_profile_accounts(self.account_data)
            self.profile_accounts = tuple(dict(a) for a in accts)
            chosen: Mapping[str, Any] = {}
            if self._explicit_account_id:
                for cand in accts:
                    if str(cand.get("account_number") or "") == self._explicit_account_id:
                        chosen = cand
                        break
            if not chosen and accts:
                chosen = accts[0]
            self.account_id = self._explicit_account_id or str(chosen.get("account_number") or "")
            self.account_type = str(chosen.get("type") or "margin")
            self.all_data = {
                "exchange_name": self.exchange_name,
                "symbol_name": self.symbol_name,
                "asset_type": self.asset_type,
                "local_update_time": self.local_update_time,
                "account_id": self.account_id,
                "account_type": self.account_type,
                "classification": str(chosen.get("classification") or ""),
                "status": str(chosen.get("status") or ""),
                "day_trader": bool(chosen.get("day_trader", False)),
                "option_level": chosen.get("option_level"),
                "profile_account_count": len(self.profile_accounts),
                "total_margin": self.total_margin,
                "total_available_margin": self.total_available_margin,
                "total_used_margin": self.total_used_margin,
                "total_unrealized_profit": self.total_unrealized_profit,
                "total_wallet_balance": self.total_wallet_balance,
            }
            self.has_been_init_data = True
            return self

        metrics = extract_tradier_balance_metrics(self.account_data)
        self.account_id = self._explicit_account_id or str(metrics["account_number"] or "")
        self.account_type = str(metrics["account_type"] or "margin")
        self.total_margin = float(metrics["total_equity"])
        self.total_available_margin = float(metrics["stock_buying_power"])
        self.total_used_margin = float(metrics["used_margin"])
        self.total_unrealized_profit = float(metrics["open_pl"])
        self.total_wallet_balance = float(metrics["total_cash"])
        self.option_buying_power = float(metrics["option_buying_power"])
        self.day_trade_buying_power = float(metrics["day_trade_buying_power"])
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "local_update_time": self.local_update_time,
            "account_id": self.account_id,
            "account_type": self.account_type,
            "total_margin": self.total_margin,
            "total_available_margin": self.total_available_margin,
            "total_used_margin": self.total_used_margin,
            "total_unrealized_profit": self.total_unrealized_profit,
            "total_wallet_balance": self.total_wallet_balance,
            "option_buying_power": self.option_buying_power,
            "day_trade_buying_power": self.day_trade_buying_power,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name or "TRADIER")

    def get_symbol_name(self) -> str | None:
        return self.symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type or "STK")

    def get_server_time(self) -> float | None:
        return self.server_time

    def get_local_update_time(self) -> float:
        return float(self.local_update_time or 0.0)

    def get_account_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_id

    def get_account_type(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_type

    def get_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_margin

    def get_total_margin(self) -> float | None:
        return self.get_margin()

    def get_used_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_used_margin

    def get_total_used_margin(self) -> float | None:
        return self.get_used_margin()

    def get_available_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_available_margin

    def get_total_available_margin(self) -> float | None:
        return self.get_available_margin()

    def get_unrealized_profit(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_unrealized_profit

    def get_total_unrealized_profit(self) -> float | None:
        return self.get_unrealized_profit()

    def get_total_wallet_balance(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_wallet_balance
