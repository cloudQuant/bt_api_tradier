"""Tradier Brokerage US Equities & Listed Options L1 provider for `bt_api` (`bt_api_base` 1.x)."""

from __future__ import annotations

from typing import Any

__version__ = "1.0.0"

__all__ = [
    "__version__",
    "build_manifest",
]


def build_manifest() -> Any:
    """Lazy re-export of `bt_api_tradier.manifest:build_manifest`."""
    from bt_api_tradier.manifest import build_manifest as _build_manifest

    return _build_manifest()
