"""Regression tests for Iteration 02 Alibaba Open Code Review (`OCR-01`..`OCR-10`)."""

from __future__ import annotations

import queue
from decimal import Decimal

import httpx
from bt_api_base.contracts.models import OrderSnapshot

from bt_api_tradier.containers import (
    TradierOptionContractData,
    TradierOrderData,
    TradierPositionData,
    TradierSymbolData,
    TradierTickerData,
    TradierTradeData,
)
from bt_api_tradier.direct_write_provider import project_tradier_order_snapshot
from bt_api_tradier.feeds.stock import TradierRequestDataStock
from bt_api_tradier.live_route_driver import TradierLiveRouteDriver
from bt_api_tradier.manifest import build_manifest
from bt_api_tradier.normalization import clean_tradier_str
from bt_api_tradier.symbol_codec import TradierSymbolCodec
from bt_api_tradier.websocket import TradierAccountStream


def test_ocr_01_tradier_null_string_sentinel_sanitization_across_driver_containers_and_ws() -> None:
    assert clean_tradier_str(None) is None
    assert clean_tradier_str(True) is None
    assert clean_tradier_str("  ") is None
    assert clean_tradier_str("null") is None
    assert clean_tradier_str("NULL", upper=True) is None
    assert clean_tradier_str("None") is None
    assert clean_tradier_str(" aapl ", upper=True) == "AAPL"

    # 1. Equity open orders carrying `"option_symbol": "null", "tag": "null"` MUST NOT be
    # misclassified as options or dropped by `TRADIER___STK.fetch_open_orders`!
    raw_order_row = {
        "id": 92001,
        "type": "limit",
        "symbol": "AAPL",
        "option_symbol": "null",
        "tag": "null",
        "partner_id": "null",
        "reason_description": "null",
        "side": "buy",
        "quantity": 10.0,
        "status": "open",
        "duration": "day",
        "price": 220.0,
        "class": "equity",
    }

    def _handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"orders": {"order": raw_order_row}})

    manifest = build_manifest()
    feed = TradierRequestDataStock(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="trd-ocr01-tok",
        transport=httpx.MockTransport(_handler),
    )
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        feed=feed,
    ) as drv:
        open_orders = drv.fetch_open_orders("VA00001234")
        assert len(open_orders) == 1
        assert open_orders[0].order_id == "92001"
        assert open_orders[0].symbol == "AAPL"
        assert open_orders[0].client_order_id is None
        assert "option_symbol" not in open_orders[0].venue_extensions
        assert "reason_description" not in open_orders[0].venue_extensions

    # 2. Snapshot projection & all containers scrub `"null"` sentinels cleanly to `None`
    proj = project_tradier_order_snapshot(
        {"order": raw_order_row},
        route="TRADIER___STK",
        account_id="VA00001234",
        codec=TradierSymbolCodec("STK"),
        symbol_fallback="AAPL",
    )
    assert proj.symbol == "AAPL"
    assert proj.client_order_id is None
    assert "option_symbol" not in proj.venue_extensions
    assert "reason_description" not in proj.venue_extensions

    ord_c = TradierOrderData({"order": raw_order_row}, "AAPL", "STK", True).init_data()
    assert ord_c.order_symbol_name == "AAPL"
    assert ord_c.option_symbol is None
    assert ord_c.client_order_id is None
    assert ord_c.reason_description is None

    pos_c = TradierPositionData(
        {
            "positions": {
                "position": {
                    "id": 101,
                    "symbol": "AAPL",
                    "quantity": 10.0,
                    "cost_basis": 2200.0,
                    "date_acquired": "null",
                    "mark_price": "null",
                }
            }
        },
        "AAPL",
        "STK",
        True,
    ).init_data()
    assert pos_c.date_acquired is None
    assert pos_c.server_time is None

    opt_c = TradierOptionContractData(
        {
            "symbol": "AAPL261218C00200000",
            "underlying": "null",
            "root_symbol": "null",
            "option_type": "null",
            "expiration_date": "null",
            "greeks": {"updated_at": "null", "delta": 0.5},
        },
        "AAPL261218C00200000",
        "OPT",
        True,
    ).init_data()
    assert opt_c.underlying is None
    assert opt_c.root_symbol is None
    assert opt_c.option_type is None
    assert opt_c.expiration_date is None
    assert opt_c.greeks_updated_at is None

    sym_c = TradierSymbolData(
        {"symbol": "AAPL", "description": "null", "exchange": "null", "type": "null"}, True
    ).init_data()
    assert sym_c.description is None
    assert sym_c.listing_exchange is None
    assert sym_c.security_type is None

    tk_c = TradierTickerData(
        {"symbol": "AAPL", "bid": 225.0, "ask": 225.1, "bidexch": "null", "askexch": "null"},
        "AAPL",
        "STK",
        True,
    ).init_data()
    assert tk_c.bid_exchange is None
    assert tk_c.ask_exchange is None

    trd_c = TradierTradeData(
        {
            "id": "null",
            "order_id": "null",
            "symbol": "AAPL",
            "price": 225.0,
            "quantity": 5.0,
            "type": "null",
        },
        "AAPL",
        "STK",
        True,
    ).init_data()
    assert trd_c.trade_id is not None and trd_c.trade_id.startswith("trd-")
    assert trd_c.order_id is None
    assert trd_c.trade_type is None

    # 3. `TradierAccountStream` ignores `"option_symbol": "null"` and `"tag": "null"`
    acct_ws = TradierAccountStream(
        route="TRADIER___STK",
        account_id="VA00001234",
        environment="live",
        session_id="ocr01-sess",
    )
    acct_ws.start()
    try:
        evs = acct_ws.ingest_raw_frame(
            '{"event":"order","id":77,"symbol":"AAPL","option_symbol":"null",'
            '"tag":"null","side":"buy","quantity":10,"status":"open"}'
        )
        assert len(evs) == 1
        snap_ws = evs[0].payload
        assert isinstance(snap_ws, OrderSnapshot)
        assert snap_ws.symbol == "AAPL"
        assert snap_ws.client_order_id is None
        assert snap_ws.quantity == Decimal("10")
    finally:
        acct_ws.stop()
