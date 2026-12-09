"""Frozen-safe Tradier Historical OHLCV & Intraday TimeSales Bar container.

Supports both official Tradier bar endpoints (`https://docs.tradier.com/`):
1. `GET /markets/history` (`daily`, `weekly`, `monthly`): `history.day` OHLCV array/object
   (or `"history": "null"`).
2. `GET /markets/timesales` (`1min`, `5min`, `15min`): `series.data` OHLCV + `vwap` array/object
   (or `"series": "null"`).
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.models import BarSnapshot

from bt_api_tradier.containers._helpers import (
    decode_tradier_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    unwrap_tradier_items,
)
from bt_api_tradier.normalization import parse_tradier_timestamp_utc, to_decimal

__all__ = [
    "TradierBarData",
    "extract_tradier_bar_rows",
    "project_tradier_bar_snapshots",
]


def extract_tradier_bar_rows(raw: Any) -> tuple[Mapping[str, Any], ...]:
    """Extract OHLCV dicts from `/markets/history` (`day`) or `/markets/timesales` (`data`)."""
    if isinstance(raw, Mapping):
        if "history" in raw:
            return unwrap_tradier_items(raw, outer_key="history", inner_key="day")
        if "series" in raw:
            return unwrap_tradier_items(raw, outer_key="series", inner_key="data")
        if "day" in raw:
            return unwrap_tradier_items(raw, outer_key="day", inner_key="day")
        if "data" in raw:
            return unwrap_tradier_items(raw, outer_key="data", inner_key="data")
        return (raw,)
    if isinstance(raw, list | tuple):
        return tuple(r for r in raw if isinstance(r, Mapping))
    return ()


def project_tradier_bar_snapshots(
    raw: Any,
    *,
    route: str,
    symbol: str,
    timeframe: str,
) -> tuple[BarSnapshot, ...]:
    """Project `/markets/history` or `/markets/timesales` payload into ordered `BarSnapshot`s."""
    rows = extract_tradier_bar_rows(raw)
    by_ts: dict[datetime, BarSnapshot] = {}
    for row in rows:
        ts_val = (
            row.get("timestamp")
            if row.get("timestamp") is not None
            else (row.get("time") if row.get("time") is not None else row.get("date"))
        )
        if ts_val is None:
            continue
        open_dt = parse_tradier_timestamp_utc(ts_val)
        fallback_px = row.get("price")
        o_px = to_decimal(row.get("open") if row.get("open") is not None else fallback_px, "0")
        h_px = to_decimal(row.get("high") if row.get("high") is not None else fallback_px, "0")
        l_px = to_decimal(row.get("low") if row.get("low") is not None else fallback_px, "0")
        c_px = to_decimal(row.get("close") if row.get("close") is not None else fallback_px, "0")
        vol = to_decimal(row.get("volume"), "0")
        if min(o_px, h_px, l_px, c_px) <= Decimal("0") or vol < Decimal("0"):
            continue
        by_ts[open_dt] = BarSnapshot(
            route=route,
            symbol=symbol,
            timeframe=timeframe,
            open_time_utc=open_dt,
            open=o_px,
            high=max(h_px, o_px, c_px),
            low=min(l_px, o_px, c_px),
            close=c_px,
            volume=vol,
            is_closed=True,
        )
    return tuple(by_ts[k] for k in sorted(by_ts))


class TradierBarData(BarData):
    """Frozen-safe Tradier Historical & Intraday TimeSales OHLCV Bar container."""

    def __init__(
        self,
        bar_info: Any,
        symbol_name: str = "",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "TRADIER"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.bar_data: Any = isolated if has_been_json_encoded else None
        self.vwap: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> TradierBarData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.bar_data = decode_tradier_json(self.bar_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        rows = extract_tradier_bar_rows(self.bar_data)
        row = rows[0] if rows else {}
        if row:
            ts_raw = (
                row.get("timestamp")
                if row.get("timestamp") is not None
                else (row.get("time") if row.get("time") is not None else row.get("date"))
            )
            ts = parse_epoch_seconds(ts_raw)
            px_fb = row.get("price")
            self.server_time = ts
            self.open_time = ts
            self.close_time = ts
            self.open_price = opt_decimal_float(
                row.get("open") if row.get("open") is not None else px_fb
            )
            self.high_price = opt_decimal_float(
                row.get("high") if row.get("high") is not None else px_fb
            )
            self.low_price = opt_decimal_float(
                row.get("low") if row.get("low") is not None else px_fb
            )
            self.close_price = opt_decimal_float(
                row.get("close") if row.get("close") is not None else px_fb
            )
            self.volume = opt_decimal_float(row.get("volume"))
            self.base_asset_volume = self.volume
            self.vwap = opt_decimal_float(row.get("vwap"))
            self.bar_status = True
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["vwap"] = self.vwap
        return data
