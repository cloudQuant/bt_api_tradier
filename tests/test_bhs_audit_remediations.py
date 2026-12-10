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


def test_bhs_02_secret_kv_redaction_oauth_state_constant_time_and_session_gen_sync() -> None:
    from bt_api_tradier.auth import verify_oauth_state
    from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider
    from bt_api_tradier.errors import redact_tradier_sensitive_data
    from bt_api_tradier.typed_ports import create_tradier_account_session_port

    # 1. URL/form/JSON secret key-value redaction even without CredentialBinding
    raw_msg = (
        'POST /oauth/accesstoken?code=authcode999&client_secret=csec888 '
        'failed: {"access_token": "tok777", "refresh_token": "ref666"}'
    )
    scrubbed = redact_tradier_sensitive_data(raw_msg)
    for leaked in ("authcode999", "csec888", "tok777", "ref666"):
        assert leaked not in scrubbed
    assert "***REDACTED***" in scrubbed

    # 2. Constant-time OAuth state verification
    assert verify_oauth_state("state-abc-123", "state-abc-123") is True
    assert verify_oauth_state("state-abc-123", "state-abc-124") is False
    assert verify_oauth_state("", "") is False
    assert verify_oauth_state("state\r\n1", "state\r\n1") is False
    assert verify_oauth_state(None, "state-abc-123") is False

    # 3. Empty/control-char OAuth code rejected before wire & session generation syncs with writer
    feed = build_mock_feed(market_type="STK", environment="sandbox")
    writer = TradierDirectWriteProvider(feed, route="TRADIER___STK")
    session = create_tradier_account_session_port(
        feed, on_generation_bump=writer.bump_session_generation
    )
    try:
        for bad_code in ("", "   ", "abc\ndef", "abc def"):
            with pytest.raises(ContractError):
                feed.exchange_oauth_access_token(code=bad_code)

        assert session.session_generation() == 1
        assert writer.current_session_generation() == 1
        assert session.refresh_and_bump() is True
        assert session.session_generation() == 2
        assert writer.current_session_generation() == 2
        assert session.bump_generation() == 3
        assert writer.current_session_generation() == 3
    finally:
        feed.disconnect()


def test_bhs_03_cold_start_amend_preserves_gtc_blocks_preview_and_validates_kwargs() -> None:
    from decimal import Decimal
    from urllib.parse import parse_qs

    from bt_api_base.contracts.models import AmendOrderRequest, OrderLifecycleStatus
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider

    def _mk_grant(
        w: TradierDirectWriteProvider, intent_id: str, coid: str | None = None
    ) -> WriteAdmissionGrant:
        nat = w.reserve_native_identity(account_id="VA00001234", client_order_id=coid)
        return WriteAdmissionGrant(
            intent_id=intent_id,
            route=w.route,
            session_generation=w.current_session_generation(),
            native_identity=nat,
        )

    opt_reqs: list[httpx.Request] = []
    opt_feed = build_mock_feed(market_type="OPT", recorded_requests=opt_reqs)
    opt_writer = TradierDirectWriteProvider(opt_feed, route="TRADIER___OPT")
    try:
        # 1. Cold-start amend (fresh writer with empty LRU cache) queries `GET /orders/9100002`
        # and preserves `duration="gtc"`, `quantity=2`, `filled_quantity=1`, and symbol check!
        bad_sym_out = opt_writer.send_single_write(
            _mk_grant(opt_writer, "bhs03-sym-mismatch"),
            "amend_order",
            AmendOrderRequest(
                symbol="MSFT261218C00400000",
                order_id="9100002",
                new_price=Decimal("32.00"),
            ),
        )
        assert bad_sym_out.status == WriteStatus.DEFINITE_REJECT
        assert bad_sym_out.error_code == "ORDER_SYMBOL_MISMATCH"

        ok_amend = opt_writer.send_single_write(
            _mk_grant(opt_writer, "bhs03-cold-amend"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL261218C00200000",
                order_id="9100002",
                new_price=Decimal("32.25"),
            ),
        )
        assert ok_amend.status == WriteStatus.SENT
        assert ok_amend.order is not None
        assert ok_amend.order.quantity == Decimal("2")
        assert ok_amend.order.filled_quantity == Decimal("1")
        assert ok_amend.order.status == OrderLifecycleStatus.PARTIALLY_FILLED
        assert ok_amend.order.venue_extensions["duration"] == "gtc"
        put_reqs = [r for r in opt_reqs if r.method == "PUT"]
        assert len(put_reqs) == 1
        put_form = parse_qs(put_reqs[0].content.decode("utf-8"))
        assert put_form["duration"] == ["gtc"]
        assert put_form["type"] == ["limit"]
        assert put_form["price"] == ["32.25"]

        # 2. `raw:place_option_order` rejects `preview=True` (`PREVIEW_IS_READ_ONLY`)
        prev_rej = opt_writer.send_single_write(
            _mk_grant(opt_writer, "bhs03-preview-rej"),
            "raw:place_option_order",
            {
                "option_symbol": "AAPL261218C00200000",
                "side": "buy_to_open",
                "quantity": 1,
                "order_type": "limit",
                "price": Decimal("31.50"),
                "preview": True,
            },
        )
        assert prev_rej.status == WriteStatus.DEFINITE_REJECT
        assert prev_rej.error_code == "PREVIEW_IS_READ_ONLY"

        # 3. `raw:place_multileg_order` projects and tracks `OrderSnapshot`
        ml_out = opt_writer.send_single_write(
            _mk_grant(opt_writer, "bhs03-multileg", coid="TRD-ML-001"),
            "raw:place_multileg_order",
            {
                "symbol": "AAPL",
                "order_type": "debit",
                "duration": "gtc",
                "price": Decimal("2.15"),
                "tag": "TRD-ML-001",
                "legs": [
                    {
                        "option_symbol": "AAPL261218C00200000",
                        "side": "buy_to_open",
                        "quantity": 1,
                    },
                    {
                        "option_symbol": "AAPL261218C00210000",
                        "side": "sell_to_open",
                        "quantity": 1,
                    },
                ],
            },
        )
        assert ml_out.status == WriteStatus.SENT
        assert ml_out.order is not None
        assert ml_out.order.order_id == "9100099"
        assert ml_out.order.venue_extensions["native_order_type"] == "debit"
        assert ml_out.order.venue_extensions["duration"] == "gtc"
        assert opt_writer.lookup_venue_order_id("TRD-ML-001", account_id="VA00001234") == "9100099"

        # 4. `make_order` forwards `stop_price` + `underlying` and rejects unknown kwargs
        with pytest.raises(ContractError):
            opt_feed.make_order("AAPL261218C00200000", 1, Decimal("31.0"), typo_flag=True)
        opt_feed.make_order(
            "AAPL261218C00200000",
            1,
            Decimal("30.00"),
            order_type="stop_limit",
            stop_price=Decimal("30.50"),
            underlying="AAPL",
        )
        last_post_form = parse_qs(opt_reqs[-1].content.decode("utf-8"))
        assert last_post_form["stop"] == ["30.5"]
        assert last_post_form["symbol"] == ["AAPL"]
    finally:
        opt_feed.disconnect()


def test_bhs_04_fill_side_zero_bid_option_bool_qty_and_microsecond_timestamp() -> None:
    import queue
    from datetime import UTC, date, datetime
    from decimal import Decimal

    from bt_api_base.contracts.models import OrderSide

    from bt_api_tradier.containers import TradierOrderBookData, TradierTickerData, TradierTradeData
    from bt_api_tradier.feeds.option import TradierRequestDataOption
    from bt_api_tradier.live_route_driver import create_tradier_live_route_driver
    from bt_api_tradier.manifest import build_manifest
    from bt_api_tradier.normalization import parse_tradier_timestamp_utc

    # 1. Low-premium high-commission closing option SELL (`quantity=-1, price=0.01,
    # commission=1.30, amount=-0.30`) MUST stay SELL (never inverted to BUY!), while non-trade
    # option expiration (`price=0.0, option_type='expiration'`) is skipped!
    hist_payload = {
        "history": {
            "event": [
                {
                    "amount": -0.30,
                    "date": "2026-12-09T15:10:00.000Z",
                    "type": "option",
                    "option": {
                        "commission": 1.30,
                        "description": "CALL AAPL 12/18/26 200",
                        "option_type": "call",
                        "price": 0.01,
                        "quantity": -1.0,
                        "symbol": "AAPL261218C00200000",
                        "trade_type": "option",
                    },
                },
                {
                    "amount": 0.0,
                    "date": "2026-12-09T21:00:00.000Z",
                    "type": "option",
                    "option": {
                        "commission": 0.0,
                        "description": "EXPIRED CALL AAPL",
                        "option_type": "expiration",
                        "price": 0.0,
                        "quantity": -1.0,
                        "symbol": "AAPL261218C00200000",
                        "trade_type": "option",
                    },
                },
            ]
        }
    }
    trd_c = TradierTradeData(
        hist_payload, "AAPL261218C00200000", "OPT", has_been_json_encoded=True
    ).init_data()
    assert trd_c.get_trade_side() == "SELL"
    assert trd_c.get_trade_volume() == 1.0

    # Also verify via `TradierLiveRouteDriver.fetch_fills` + zero-bid deep OTM option quote
    otm_quote = {
        "quotes": {
            "quote": {
                "symbol": "AAPL261218C00350000",
                "type": "option",
                "bid": 0.0,
                "bidsize": 0,
                "ask": 0.05,
                "asksize": 12,
                "last": None,
            }
        }
    }

    def _custom_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/history"):
            return httpx.Response(200, json=hist_payload)
        return httpx.Response(200, json=otm_quote)

    manifest = build_manifest()
    opt_desc = manifest.routes["TRADIER___OPT"]
    opt_feed = TradierRequestDataOption(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="trd-tok-bhs04",
        transport=httpx.MockTransport(_custom_handler),
    )
    drv = create_tradier_live_route_driver(
        manifest=manifest, descriptor=opt_desc, feed=opt_feed
    )
    try:
        fills, _cur = drv.fetch_fills("VA00001234")
        assert len(fills) == 1
        assert fills[0].side == OrderSide.SELL
        assert fills[0].quantity == Decimal("1")
        assert fills[0].price == Decimal("0.01")
        assert fills[0].fee == Decimal("1.30")

        # 2. Deep OTM option with `bid=0.0, ask=0.05` keeps `bid_price=Decimal("0")` on Ticker,
        # while Level-1 OrderBook filters non-executable `bid=0.0` level cleanly!
        tk_snap = drv.get_ticker("AAPL261218C00350000")
        assert tk_snap.bid_price == Decimal("0")
        assert tk_snap.ask_price == Decimal("0.05")
        ob_c = TradierOrderBookData(
            otm_quote, "AAPL261218C00350000", "OPT", has_been_json_encoded=True
        ).init_data()
        bids, asks = ob_c.extract_decimal_levels()
        assert bids == ()
        assert asks == ((Decimal("0.05"), Decimal("12")),)
        # Totally dead quote (`bid=0, ask=0, last=0`) still returns None prices
        dead_decs = TradierTickerData(
            {"symbol": "DEAD", "bid": 0.0, "ask": 0.0, "last": 0.0},
            "DEAD",
            "STK",
            has_been_json_encoded=True,
        ).extract_decimals_usd()
        assert dead_decs["bid_price"] is None
        assert dead_decs["ask_price"] is None

        # 3. `bool` rejected on quantity and price (`isinstance(True, int)` hazard)
        with pytest.raises(TypeError):
            opt_feed.place_option_order(
                option_symbol="AAPL261218C00200000",
                side="buy_to_open",
                quantity=True,
                price=Decimal("1.00"),
            )
        with pytest.raises(TypeError):
            opt_feed.place_option_order(
                option_symbol="AAPL261218C00200000",
                side="buy_to_open",
                quantity=1,
                price=True,
            )
    finally:
        drv.close()

    # 4. Microsecond / nanosecond / extreme timestamps never crash, and `date` == YYYY-MM-DD
    expected_dt = datetime(2025, 12, 9, 15, 0, 0, tzinfo=UTC)
    assert parse_tradier_timestamp_utc(1765292400) == expected_dt
    assert parse_tradier_timestamp_utc(1765292400000) == expected_dt
    assert parse_tradier_timestamp_utc(1765292400000000) == expected_dt
    assert parse_tradier_timestamp_utc(1765292400000000000) == expected_dt
    assert parse_tradier_timestamp_utc("1765292400000000") == expected_dt
    assert parse_tradier_timestamp_utc(10**30).tzinfo == UTC
    assert parse_tradier_timestamp_utc(date(2026, 12, 8)) == parse_tradier_timestamp_utc(
        "2026-12-08"
    )
