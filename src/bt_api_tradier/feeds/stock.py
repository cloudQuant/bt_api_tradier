"""Tradier US Equities & ETFs REST feed (`TRADIER___STK`)."""

from __future__ import annotations

from typing import Any

from bt_api_tradier.feeds.request_base import TradierRequestData

__all__ = ["TradierRequestDataStock"]


class TradierRequestDataStock(TradierRequestData):
    """REST feed bound to `TRADIER___STK` (`asset_type='STK'`)."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        merged = dict(kwargs)
        merged["asset_type"] = "STK"
        merged.setdefault("exchange_name", "TRADIER___STK")
        super().__init__(data_queue, **merged)
