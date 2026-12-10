"""Tests for 38-endpoint `TradierRequestData` REST client and Market/Account WebSocket streams."""

from __future__ import annotations

import json
from decimal import Decimal
from urllib.parse import parse_qs

import httpx
import pytest
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.contracts.errors import CapabilityNotSupportedError
from bt_api_base.contracts.models import (
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderSnapshot,
    TickerSnapshot,
)

from bt_api_tradier.environment import LIVE_REST_BASE_URL, SANDBOX_REST_BASE_URL
from bt_api_tradier.websocket import (
    TradierAccountStream,
    TradierMarketStream,
    build_http_market_stream_params,
)
from tests.conftest import build_mock_feed, load_golden


class _FakeWsConn:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.closed = False

    def send(self, payload: str) -> None:
        self.sent.append(payload)

    def close(self) -> None:
        self.closed = True


def test_rest_feed_sandbox_and_live_endpoints_and_quirks() -> None:
    recorded: list[httpx.Request] = []
    feed = build_mock_feed(market_type="STK", environment="sandbox", recorded_requests=recorded)
    try:
        assert feed.get_environment_info()["rest_base_url"] == SANDBOX_REST_BASE_URL
        assert feed.get_environment_info()["rate_limit_per_min"] == 60
        assert feed.get_environment_info()["streaming_supported"] is False

        # 1. Partner OAuth URL and token refresh
        auth_url = feed.get_oauth_authorize_url(state="st1")
        assert auth_url.startswith(SANDBOX_REST_BASE_URL)
        assert "scope=" in auth_url

        refreshed = feed.refresh_oauth_access_token()
        assert refreshed.get_input_data()["access_token"] == "trd-refreshed-demo-token-0001"

        # 2. User profile, balances, historical balances, positions, history, gainloss, deals
        prof = feed.get_user_profile().get_data()[0]
        assert prof.get_account_id() == "VA00001234"

        bal = feed.get_balance().get_data()[0]
        assert bal.get_available_margin() == pytest.approx(176001.00)

        hist_bal = feed.get_historical_balances(period="MONTH").get_input_data()
        assert "balances" in hist_bal

        positions = feed.get_positions().get_data()
        assert len(positions) == 2

        deals = feed.get_deals("AAPL").get_data()
        assert len(deals) == 2

        gl = feed.get_gainloss().get_input_data()
        assert "gainloss" in gl

        # 3. Orders, open orders, query single order, position groups CRUD
        all_orders = feed.get_orders().get_data()
        assert len(all_orders) == 3
        open_orders = feed.get_open_orders().get_data()
        assert len(open_orders) == 2
        single = feed.query_order("AAPL", "9100001").get_data()[0]
        assert single.get_order_id() == "9100001"

        assert "position_groups" in feed.get_position_groups().get_input_data()
        assert "position_groups" in (
            feed.create_position_group(
                label="AAPL Covered Call",
                symbols=["AAPL", "AAPL261218C00200000"],
            ).get_input_data()
        )
        assert feed.delete_position_group("pg-001").get_input_data()["status"] == "ok"

        # 4. Trading: preview (`operation_kind='read'`), equity, multileg, OTOCO, Change, Cancel
        prev = feed.preview_order(
            symbol="AAPL",
            side="buy",
            quantity=10,
            order_type="limit",
            price=Decimal("224.50"),
        ).get_input_data()
        assert prev["order"]["cost"] == pytest.approx(2245.00)

        eq_ord = feed.place_equity_order(
            symbol="AAPL",
            side="buy",
            quantity=10,
            order_type="limit",
            price=Decimal("224.50"),
            tag="TRD-PLACE-0099",
        ).get_data()[0]
        assert eq_ord.get_order_id() == "9100099"
        # Placement ack `"status": "ok"` MUST map to SUBMITTED, never COMPLETED!
        assert eq_ord.get_order_status() == OrderStatus.SUBMITTED

        mleg = feed.place_multileg_order(
            symbol="AAPL",
            order_type="debit",
            duration="day",
            price=Decimal("5.20"),
            legs=[
                {"option_symbol": "AAPL261218C00200000", "side": "buy_to_open", "quantity": 1},
                {"option_symbol": "AAPL261218C00210000", "side": "sell_to_open", "quantity": 1},
            ],
        ).get_data()[0]
        assert mleg.get_order_status() == OrderStatus.SUBMITTED

        otoco = feed.place_otoco_order(
            duration="day",
            legs=[
                {
                    "symbol": "AAPL",
                    "side": "buy",
                    "quantity": 10,
                    "type": "limit",
                    "price": Decimal("224.00"),
                },
                {
                    "symbol": "AAPL",
                    "side": "sell",
                    "quantity": 10,
                    "type": "limit",
                    "price": Decimal("235.00"),
                },
                {
                    "symbol": "AAPL",
                    "side": "sell",
                    "quantity": 10,
                    "type": "stop",
                    "stop": Decimal("218.00"),
                },
            ],
        ).get_data()[0]
        assert otoco.get_order_id() == "9100099"

        # Official Tradier Change Order forbids quantity modification!
        with pytest.raises(
            CapabilityNotSupportedError, match="does not support modifying quantity"
        ):
            feed.modify_order("9100099", order_type="limit", price=Decimal("225.00"), quantity=20)

        mod = feed.modify_order("9100099", order_type="limit", price=Decimal("225.00")).get_data()[
            0
        ]
        assert mod.get_order_id() == "9100099"

        canc = feed.cancel_order("AAPL", "9100099").get_data()[0]
        assert canc.get_order_status() == OrderStatus.CANCELED

        with pytest.raises(CapabilityNotSupportedError, match="no bulk cancel_all"):
            feed.cancel_all("AAPL")

        # 5. Market data, options chains + ORATS Greeks, bars routing, clock/calendar, watchlists
        quotes = feed.get_quotes(["AAPL", "AAPL261218C00200000"], greeks=True).get_data()
        assert len(quotes) == 2
        post_q = feed.post_quotes(["AAPL"]).get_data()
        assert len(post_q) == 1

        chains = feed.get_option_chains("AAPL", "2026-12-18", greeks=True).get_data()
        assert len(chains) == 2
        assert chains[0].delta == pytest.approx(0.8142)

        assert "expirations" in feed.get_option_expirations("AAPL").get_input_data()
        assert "strikes" in feed.get_option_strikes("AAPL", "2026-12-18").get_input_data()
        assert "symbols" in feed.lookup_option_symbols("AAPL").get_input_data()

        min_bars = feed.get_kline("AAPL", "1m", count=2).get_data()
        assert len(min_bars) == 2
        day_bars = feed.get_kline("AAPL", "1d", count=2).get_data()
        assert len(day_bars) == 2

        assert feed.get_market_clock().get_input_data()["clock"]["state"] == "open"
        assert (
            feed.get_market_calendar(month=12, year=2026).get_input_data()["calendar"]["month"]
            == 12
        )
        assert len(feed.get_etb_securities().get_data()) == 2
        assert len(feed.search_markets("Apple").get_data()) == 2
        assert len(feed.lookup_markets("AAP").get_data()) == 2
        assert "watchlists" in feed.get_watchlists().get_input_data()

        # Sandbox strictly refuses streaming session creation per official FAQ!
        with pytest.raises(CapabilityNotSupportedError, match="Streaming is not supported"):
            feed.create_market_stream_session()

        # Verify all requests hit sandbox.tradier.com, never api.tradier.com!
        assert all(req.url.host == "sandbox.tradier.com" for req in recorded)
        post_order_reqs = [
            req for req in recorded if req.method == "POST" and req.url.path.endswith("/orders")
        ]
        assert any(
            parse_qs(req.content.decode("utf-8")).get("preview") == ["true"]
            for req in post_order_reqs
        )
    finally:
        feed.disconnect()


def test_empty_null_positions_and_orders_quirk() -> None:
    feed = build_mock_feed(empty_positions_orders=True)
    try:
        assert feed.get_positions().get_data() == []
        assert feed.get_orders().get_data() == []
        assert feed.get_open_orders().get_data() == []
    finally:
        feed.disconnect()


def test_live_market_and_account_websocket_streams_and_sandbox_rejection() -> None:
    # 1. Sandbox stream MUST fail closed per official Tradier FAQ
    sbx_feed = build_mock_feed(environment="sandbox")
    try:
        sbx_stream = TradierMarketStream(route="TRADIER___STK", feed=sbx_feed)
        with pytest.raises(CapabilityNotSupportedError, match="not available"):
            sbx_stream.start()
    finally:
        sbx_feed.disconnect()

    # 2. Live production Market & Account WebSockets
    live_reqs: list[httpx.Request] = []
    live_feed = build_mock_feed(environment="live", recorded_requests=live_reqs)
    fake_mkt_ws = _FakeWsConn()
    fake_acct_ws = _FakeWsConn()
    try:
        assert live_feed.get_environment_info()["rest_base_url"] == LIVE_REST_BASE_URL
        assert live_feed.get_environment_info()["rate_limit_per_min"] == 120

        mkt_stream = TradierMarketStream(
            route="TRADIER___STK",
            feed=live_feed,
            ws_connector=lambda _url: fake_mkt_ws,
        )
        mkt_stream.start()
        assert mkt_stream.session_id == "04182756-7f9a-4b11-9c22-demo00000001"

        # Subscribe AAPL, then dynamically add SPY on the same open WS without reconnecting
        mkt_stream.subscribe(["AAPL"])
        mkt_stream.subscribe(["SPY"])
        assert mkt_stream.is_healthy is True
        assert len(fake_mkt_ws.sent) == 2
        last_sub = json.loads(fake_mkt_ws.sent[-1])
        assert last_sub["symbols"] == ["AAPL", "SPY"]
        assert last_sub["linebreak"] is True
        assert last_sub["validOnly"] is True

        assert mkt_stream.session_id is not None
        http_params = build_http_market_stream_params(
            session_id=mkt_stream.session_id,
            symbols=["AAPL", "SPY"],
        )
        assert http_params["symbols"] == "AAPL,SPY"

        ws_frames = load_golden("stream_sessions_ws.json")["market_ws_frames"]
        newline_batch = (
            json.dumps(ws_frames["quote_aapl"])
            + "\n"
            + json.dumps(ws_frames["trade_aapl"])
            + "\n"
        )
        envelopes = mkt_stream.ingest_raw_frame(newline_batch)
        assert len(envelopes) == 3
        page = mkt_stream.poll_events()
        tickers = [ev.payload for ev in page.events if isinstance(ev.payload, TickerSnapshot)]
        books = [ev.payload for ev in page.events if isinstance(ev.payload, OrderBookSnapshot)]
        assert tickers[-1].last_price == Decimal("225.45")
        assert tickers[-1].bid_price == Decimal("225.42")
        assert tickers[-1].bid_size == Decimal("1400")  # 14 round lots * 100 shares
        assert books[0].bids == ((Decimal("225.42"), Decimal("1400")),)
        mkt_stream.stop()
        assert fake_mkt_ws.closed is True

        # Option Market Stream (`1` contract = `1`, NOT multiplied by 100)
        opt_stream = TradierMarketStream(
            route="TRADIER___OPT",
            environment="live",
            session_id="opt-sid-1",
        )
        opt_stream.start()
        opt_stream.subscribe(["AAPL261218C00200000"])
        opt_evs = opt_stream.ingest_raw_frame(json.dumps(ws_frames["quote_option"]))
        opt_tk = opt_evs[0].payload
        assert isinstance(opt_tk, TickerSnapshot)
        assert opt_tk.bid_size == Decimal("20")
        opt_stream.stop()

        # Account Order Event WebSocket Stream (`heartbeat` + non-coalesceable `order` events)
        acct_stream = TradierAccountStream(
            route="TRADIER___STK",
            account_id="VA00001234",
            feed=live_feed,
            ws_connector=lambda _url: fake_acct_ws,
        )
        acct_stream.start()
        assert acct_stream.session_id == "88219310-1a2b-4c3d-9e00-demo00000002"
        acct_frames = load_golden("stream_sessions_ws.json")["account_ws_frames"]
        hb_evs = acct_stream.ingest_raw_frame(json.dumps(acct_frames["heartbeat"]))
        assert hb_evs == ()
        assert acct_stream.heartbeat_count == 1

        ord_evs = acct_stream.ingest_raw_frame(json.dumps(acct_frames["order_filled"]))
        assert len(ord_evs) == 1
        assert ord_evs[0].coalesceable is False
        ord_snap = ord_evs[0].payload
        assert isinstance(ord_snap, OrderSnapshot)
        assert ord_snap.order_id == "9100099"
        assert ord_snap.status == OrderLifecycleStatus.FILLED
        assert ord_snap.filled_quantity == Decimal("10")
        assert ord_snap.avg_fill_price == Decimal("224.48")
        acct_stream.stop()
    finally:
        live_feed.disconnect()
