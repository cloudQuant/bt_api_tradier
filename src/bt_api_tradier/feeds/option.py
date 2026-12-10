"""Tradier US Listed Options REST feed (`TRADIER___OPT`)."""

from __future__ import annotations

from typing import Any

from bt_api_tradier.feeds.request_base import TradierRequestData

__all__ = ["TradierRequestDataOption"]


class TradierRequestDataOption(TradierRequestData):
    """REST feed bound to `TRADIER___OPT` (`asset_type='OPT'`)."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        merged = dict(kwargs)
        merged["asset_type"] = "OPT"
        merged.setdefault("exchange_name", "TRADIER___OPT")
        super().__init__(data_queue, **merged)
