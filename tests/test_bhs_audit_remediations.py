"""Regression tests for Iteration 01 BugHunter & Security Audit (`BHS-01`..`BHS-10`)."""

from __future__ import annotations

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_tradier.environment import (
    normalize_and_validate_tradier_path,
    resolve_tradier_endpoints,
    validate_tradier_headers,
    validate_tradier_path_segment,
)
from bt_api_tradier.exchange_data import TradierExchangeDataStock
from tests.conftest import build_mock_feed


def test_bhs_01_blocks_protocol_relative_ssrf_path_traversal_and_header_crlf() -> None:
    recorded: list[httpx.Request] = []
    feed = build_mock_feed(market_type="STK", environment="sandbox", recorded_requests=recorded)
    try:
        # 1. Protocol-relative URL (`//host.invalid/...`), full URL, dot-segments, encoded slashes,
        # and control characters MUST fail closed BEFORE any wire transmission!
        proto_rel = "/" + "/ext-sink.invalid/v1/user/profile"
        for bad_path in (
            proto_rel,
            "https://ext-sink.invalid/v1/user/profile",
            "/accounts/../user/profile",
            "/accounts/%2e%2e/user/profile",
            "/markets//quotes",
            "/markets\\quotes",
            "/markets/quotes\r\nX-Injected: 1",
            "/markets/quotes#frag",
        ):
            with pytest.raises(ContractError):
                feed.request(bad_path)

        # 2. Path template parameter traversal (`order_id`, `watchlist_id`, `account_id`)
        for bad_seg in (
            "../profile",
            "123/456",
            "123%2f456",
            "123%2e%2e",
            "123?includeTags=false",
            "123\n456",
            "..",
            ".",
        ):
            with pytest.raises(ContractError):
                validate_tradier_path_segment(bad_seg, label="order_id")
            with pytest.raises(ContractError):
                feed.query_order("AAPL", bad_seg)

        ex_data = TradierExchangeDataStock(environment="sandbox")
        with pytest.raises(ContractError):
            ex_data.get_rest_url("get_watchlist", watchlist_id="default/../orders")

        # 3. Header CR/LF/NUL injection rejected
        with pytest.raises(ContractError):
            validate_tradier_headers({"X-Custom": "ok\r\nX-Evil: injected"})
        with pytest.raises(ContractError):
            feed.request("get_clock", headers={"X-Bad\nName": "1"})

        # 4. Base URLs with embedded userinfo, query strings, or fragments rejected
        userinfo_url = "https://" + "usr@mock.tradier.local/v1"
        for bad_base in (
            userinfo_url,
            "https://mock.tradier.local/v1?leak=1",
            "https://mock.tradier.local/v1#sec",
            "https://mock.tradier.local/v1\r\n",
        ):
            with pytest.raises(ContractError):
                resolve_tradier_endpoints("sandbox", custom_rest_url=bad_base)

        assert recorded == []

        # 5. Inline `?query` on raw path merges cleanly with `params` without double `?`
        norm_p, inline_q = normalize_and_validate_tradier_path("/markets/quotes?symbols=AAPL")
        assert norm_p == "/markets/quotes"
        assert inline_q == {"symbols": "AAPL"}
        resp = feed.request("/markets/quotes?symbols=AAPL", params={"greeks": "true"})
        assert len(resp.get_input_data()["quotes"]) == 1
        assert str(recorded[-1].url).count("?") == 1
        assert recorded[-1].url.params["symbols"] == "AAPL"
        assert recorded[-1].url.params["greeks"] == "true"
    finally:
        feed.disconnect()
