"""Frozen-safe Tradier Option Chain Contract & ORATS Greeks container (`/markets/options/chains`).

Official Tradier `GET /v1/markets/options/chains` (`greeks=true`) fields
(`https://docs.tradier.com/brokerage-api/markets/get-options-chains`):
- Contract & Quote fields: `symbol` (OCC, e.g. `AAPL261218C00200000`), `description`, `exch`,
  `type` (`"option"`), `last`, `bid`, `ask`, `bidsize`, `asksize`, `volume`, `open_interest`,
  `underlying`, `strike`, `contract_size` (typically `100`), `expiration_date` (`YYYY-MM-DD`),
  `expiration_type` (`standard` | `weeklys` | `quarterlys` | `eom`), `option_type` (`call` | `put`),
  `root_symbol`.
- ORATS `greeks` object (`when greeks=true`): `delta`, `gamma`, `theta`, `vega`, `rho`, `phi`,
  `bid_iv`, `mid_iv`, `ask_iv`, `smv_vol`, `updated_at`.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.auto_init_mixin import AutoInitMixin
from bt_api_base.containers.greeks.greeks import GreeksData

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import clean_tradier_str, to_decimal

__all__ = [
    "TradierOptionContractData",
    "extract_tradier_option_chain_rows",
]


def extract_tradier_option_chain_rows(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Unwrap `{"options": {"option": ...}}` or `{"options": "null"}` into option contract dicts."""
    return unwrap_tradier_items(raw, outer_key="options", inner_key="option")


class TradierOptionContractData(AutoInitMixin, GreeksData):
    """Frozen-safe Tradier option chain contract + ORATS Greeks container."""

    def __init__(
        self,
        option_info: Any,
        symbol_name: str = "",
        asset_type: str = "OPT",
        has_been_json_encoded: bool = False,
        *,
        target_symbol: str | None = None,
    ) -> None:
        isolated = snapshot_payload(option_info)
        GreeksData.__init__(self, isolated, has_been_json_encoded)
        self.event = "OptionChainContractEvent"
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_symbol = target_symbol
        self.greeks_data: Any = isolated if has_been_json_encoded else None
        self.underlying: str | None = None
        self.root_symbol: str | None = None
        self.option_type: str | None = None
        self.expiration_date: str | None = None
        self.expiration_type: str | None = None
        self.strike: float | None = None
        self.contract_size: int = 100
        self.last_price: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_size: float | None = None
        self.ask_size: float | None = None
        self.volume: float | None = None
        self.open_interest: float | None = None
        self.delta: float | None = None
        self.gamma: float | None = None
        self.theta: float | None = None
        self.vega: float | None = None
        self.rho: float | None = None
        self.phi: float | None = None
        self.bid_iv: float | None = None
        self.mid_iv: float | None = None
        self.ask_iv: float | None = None
        self.smv_vol: float | None = None
        self.greeks_updated_at: str | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.greeks_data = decode_tradier_json(
                self.greeks_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        rows = extract_tradier_option_chain_rows(self.greeks_data)
        row: Mapping[str, Any] = {}
        if rows:
            want = (self._target_symbol or self.symbol_name or "").strip().upper()
            for cand in rows:
                if str(cand.get("symbol") or "").strip().upper() == want:
                    row = cand
                    break
            if not row and not self._target_symbol:
                row = rows[0]

        sym = (
            clean_tradier_str(row.get("symbol"), upper=True)
            or clean_tradier_str(self.symbol_name, upper=True)
            or ""
        )
        self.symbol_name = sym
        self.underlying = clean_tradier_str(row.get("underlying"), upper=True)
        self.root_symbol = clean_tradier_str(row.get("root_symbol"), upper=True) or self.underlying
        self.option_type = clean_tradier_str(row.get("option_type"), lower=True)
        self.expiration_date = clean_tradier_str(row.get("expiration_date"))
        self.expiration_type = clean_tradier_str(row.get("expiration_type"), lower=True)
        self.strike = opt_decimal_float(row.get("strike"))
        csize_dec = to_decimal(row.get("contract_size"), "100")
        self.contract_size = int(csize_dec) if csize_dec > Decimal("0") else 100

        self.last_price = opt_decimal_float(row.get("last"))
        self.bid_price = opt_decimal_float(row.get("bid"))
        self.ask_price = opt_decimal_float(row.get("ask"))
        self.bid_size = opt_decimal_float(row.get("bidsize"))
        self.ask_size = opt_decimal_float(row.get("asksize"))
        self.volume = opt_decimal_float(row.get("volume"))
        self.open_interest = opt_decimal_float(row.get("open_interest"))

        raw_greeks = row.get("greeks")
        greeks: Mapping[str, Any] = raw_greeks if isinstance(raw_greeks, Mapping) else {}
        self.delta = opt_decimal_float(greeks.get("delta"))
        self.gamma = opt_decimal_float(greeks.get("gamma"))
        self.theta = opt_decimal_float(greeks.get("theta"))
        self.vega = opt_decimal_float(greeks.get("vega"))
        self.rho = opt_decimal_float(greeks.get("rho"))
        self.phi = opt_decimal_float(greeks.get("phi"))
        self.bid_iv = opt_decimal_float(greeks.get("bid_iv"))
        self.mid_iv = opt_decimal_float(greeks.get("mid_iv"))
        self.ask_iv = opt_decimal_float(greeks.get("ask_iv"))
        self.smv_vol = opt_decimal_float(greeks.get("smv_vol"))
        self.greeks_updated_at = clean_tradier_str(greeks.get("updated_at"))

        self.server_time = parse_epoch_seconds(
            self.greeks_updated_at
            or row.get("trade_date")
            or row.get("bid_date")
            or row.get("ask_date")
        )
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "underlying": self.underlying,
            "root_symbol": self.root_symbol,
            "option_type": self.option_type,
            "expiration_date": self.expiration_date,
            "expiration_type": self.expiration_type,
            "strike": self.strike,
            "contract_size": self.contract_size,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_size": self.bid_size,
            "ask_size": self.ask_size,
            "volume": self.volume,
            "open_interest": self.open_interest,
            "delta": self.delta,
            "gamma": self.gamma,
            "theta": self.theta,
            "vega": self.vega,
            "rho": self.rho,
            "phi": self.phi,
            "bid_iv": self.bid_iv,
            "mid_iv": self.mid_iv,
            "ask_iv": self.ask_iv,
            "smv_vol": self.smv_vol,
            "greeks_updated_at": self.greeks_updated_at,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_delta(self) -> float | None:
        return self.delta

    def get_gamma(self) -> float | None:
        return self.gamma

    def get_theta(self) -> float | None:
        return self.theta

    def get_vega(self) -> float | None:
        return self.vega

    def get_mid_iv(self) -> float | None:
        return self.mid_iv
