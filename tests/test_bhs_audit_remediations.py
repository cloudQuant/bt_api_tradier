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


def test_bhs_05_local_paper_short_liability_close_guard_market_cash_stop_and_cross_sym() -> None:
    from dataclasses import dataclass, field
    from datetime import UTC, datetime
    from decimal import Decimal

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        CancelOrderRequest,
        OrderLifecycleStatus,
        OrderRequest,
        OrderSide,
        OrderType,
        PositionEffect,
        TickerSnapshot,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_tradier.live_route_driver import TradierLiveRouteDriver
    from bt_api_tradier.manifest import build_manifest

    @dataclass
    class _Cfg:
        account_id: str = "VA00001234"
        environment: str = "paper"
        write_enabled: bool = True
        options: dict[str, str] = field(
            default_factory=lambda: {"initial_equity_usd": "20000"}
        )

    def _g(
        drv: TradierLiveRouteDriver, intent_id: str, coid: str | None = None
    ) -> WriteAdmissionGrant:
        nat = drv.reserve_native_identity(account_id="VA00001234", client_order_id=coid)
        return WriteAdmissionGrant(
            intent_id=intent_id,
            route=drv.descriptor.route_key,
            session_generation=drv.current_session_generation(),
            native_identity=nat,
        )

    manifest = build_manifest()
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=_Cfg(),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="TRADIER___STK",
                symbol="AAPL",
                last_price=Decimal("200.00"),
                bid_price=Decimal("200.00"),
                ask_price=Decimal("200.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # 1. `sell` without LONG position MUST reject (`INVALID_POSITION_CLOSE`)
        bad_sell = drv.send_single_write(
            _g(drv, "bhs05-bad-sell"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert bad_sell.status == WriteStatus.DEFINITE_REJECT
        assert bad_sell.error_code == "INVALID_POSITION_CLOSE"

        # 2. `MARKET` BUY exceeding buying power ($20,000) MUST reject (`INSUFFICIENT_BUYING_POWER`)
        bad_mkt_buy = drv.send_single_write(
            _g(drv, "bhs05-bad-mkt-buy"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("150"),
                quantity_unit="shares",
            ),
        )
        assert bad_mkt_buy.status == WriteStatus.DEFINITE_REJECT
        assert bad_mkt_buy.error_code == "INSUFFICIENT_BUYING_POWER"

        # 3. `sell_short` 100 AAPL @ $200: equity stays $20,000 (NEVER inflates to $40,000!),
        # drops to $19,000 @ $210, rises to $21,000 @ $190, and `buy_to_cover` realizes +$1,000!
        short_out = drv.send_single_write(
            _g(drv, "bhs05-short-open"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("100"),
                quantity_unit="shares",
                position_effect=PositionEffect.OPEN,
                venue_extensions={"short": True},
            ),
        )
        assert short_out.status == WriteStatus.SENT
        assert short_out.order is not None
        assert short_out.order.status == OrderLifecycleStatus.FILLED
        assert drv.get_account_summary("VA00001234").equity == Decimal("20000.00")

        drv.seed_ticker(
            TickerSnapshot(
                route="TRADIER___STK",
                symbol="AAPL",
                last_price=Decimal("190.00"),
                bid_price=Decimal("190.00"),
                ask_price=Decimal("190.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert drv.get_account_summary("VA00001234").equity == Decimal("21000.00")
        pos_short = drv.fetch_positions("VA00001234")[0]
        assert pos_short.position_side == "SHORT"
        assert pos_short.unrealized_pnl == Decimal("1000.00")

        cover_out = drv.send_single_write(
            _g(drv, "bhs05-cover"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("100"),
                quantity_unit="shares",
                position_effect=PositionEffect.CLOSE,
            ),
        )
        assert cover_out.status == WriteStatus.SENT
        assert drv.fetch_positions("VA00001234") == ()
        assert drv.fetch_balances("VA00001234")[0].available == Decimal("21000.00")
        assert drv.get_account_summary("VA00001234").equity == Decimal("21000.00")

        # 4. `STOP_MARKET` BUY @ stop=$195 stays OPEN at $190, rejects cross-symbol cancel/amend,
        # and triggers+fills when ticker reaches $196!
        stop_out = drv.send_single_write(
            _g(drv, "bhs05-stop-buy", coid="P-STOP-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                stop_price=Decimal("195.00"),
                client_order_id="P-STOP-1",
            ),
        )
        assert stop_out.status == WriteStatus.SENT
        assert stop_out.order is not None
        assert stop_out.order.status == OrderLifecycleStatus.OPEN

        cross_cancel = drv.send_single_write(
            _g(drv, "bhs05-cross-cancel"),
            "cancel_order",
            CancelOrderRequest(symbol="MSFT", client_order_id="P-STOP-1"),
        )
        assert cross_cancel.status == WriteStatus.DEFINITE_REJECT
        assert cross_cancel.error_code == "ORDER_SYMBOL_MISMATCH"

        cross_amend = drv.send_single_write(
            _g(drv, "bhs05-cross-amend"),
            "amend_order",
            AmendOrderRequest(
                symbol="MSFT", client_order_id="P-STOP-1", new_price=Decimal("196.00")
            ),
        )
        assert cross_amend.status == WriteStatus.DEFINITE_REJECT
        assert cross_amend.error_code == "ORDER_SYMBOL_MISMATCH"

        drv.seed_ticker(
            TickerSnapshot(
                route="TRADIER___STK",
                symbol="AAPL",
                last_price=Decimal("196.00"),
                bid_price=Decimal("195.90"),
                ask_price=Decimal("196.10"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        filled_stop = drv.get_order("VA00001234", "AAPL", client_order_id="P-STOP-1")
        assert filled_stop is not None
        assert filled_stop.status == OrderLifecycleStatus.FILLED
        assert filled_stop.avg_fill_price == Decimal("196.10")


def test_bhs_06_ws_mark_reconciled_reader_loop_timesale_cancel_and_bbo_reset() -> None:
    import json
    import queue
    import time
    from decimal import Decimal

    from bt_api_base.contracts.envelopes import StreamGapNotice
    from bt_api_base.contracts.models import TickerSnapshot

    from bt_api_tradier.websocket import TradierAccountStream, TradierMarketStream

    class _FakeWsConn:
        def __init__(self, frames: list[str]) -> None:
            self.sent: list[str] = []
            self._q: queue.Queue[str] = queue.Queue()
            for fr in frames:
                self._q.put(fr)
            self.closed = False

        def send(self, data: str) -> None:
            self.sent.append(data)

        def recv(self) -> str:
            if self.closed:
                return ""
            try:
                return self._q.get(timeout=0.05)
            except queue.Empty:
                return ""

        def close(self) -> None:
            self.closed = True

    # 1. Background reader loop + `timesale` `cancel: true` filter + EOF gap + `mark_reconciled()`
    frames = [
        json.dumps(
            {"type": "quote", "symbol": "AAPL", "bid": 225.0, "bidsz": 2, "ask": 225.2, "asksz": 3}
        ),
        json.dumps({"type": "timesale", "symbol": "AAPL", "last": 999.99, "cancel": True}),
        json.dumps({"type": "timesale", "symbol": "AAPL", "last": 225.15, "cancel": False}),
    ]
    fake_conn = _FakeWsConn(frames)
    mkt_stream = TradierMarketStream(
        route="TRADIER___STK",
        environment="live",
        session_id="mkt-sess-01",
        ws_connector=lambda _url: fake_conn,
        spawn_reader=True,
    )
    mkt_stream.subscribe(["AAPL"])
    mkt_stream.start()
    try:
        deadline = time.monotonic() + 2.0
        while not mkt_stream.recovery_required and time.monotonic() < deadline:
            time.sleep(0.01)

        page = mkt_stream.poll_events()
        # Quote -> TickerSnapshot + OrderBookSnapshot, valid timesale -> TickerSnapshot,
        # canceled timesale (999.99) skipped, then EOF -> StreamGapNotice!
        tickers = [e.payload for e in page.events if isinstance(e.payload, TickerSnapshot)]
        assert len(tickers) == 2
        assert tickers[-1].last_price == Decimal("225.15")
        assert all(t.last_price != Decimal("999.99") for t in tickers)
        assert any(isinstance(e.payload, StreamGapNotice) for e in page.events)

        # Before mark_reconciled, recovery_required locks is_healthy == False
        assert mkt_stream.recovery_required is True
        assert mkt_stream.is_healthy is False
        mkt_stream.mark_reconciled()
        assert mkt_stream.recovery_required is False
        assert mkt_stream.is_healthy is True

        # Reconnect cleared stale BBO (`_last_state_by_symbol`), so post-reconnect trade frame
        # does NOT carry stale pre-disconnect bid=225.0!
        post_env = mkt_stream.ingest_raw_frame(
            json.dumps({"type": "trade", "symbol": "AAPL", "price": 226.00, "size": 100})
        )
        post_tk = post_env[0].payload
        assert isinstance(post_tk, TickerSnapshot)
        assert post_tk.last_price == Decimal("226.00")
        assert post_tk.bid_price is None
    finally:
        mkt_stream.stop()

    # 2. `TradierAccountStream`: `trigger_reconnect()` + `mark_reconciled()` + `session_generation`
    acct_stream = TradierAccountStream(
        route="TRADIER___STK",
        account_id="VA00001234",
        environment="live",
        session_id="acct-sess-01",
    )
    acct_stream.start()
    try:
        assert acct_stream.is_healthy is True
        with pytest.raises(ContractError):
            acct_stream.ingest_raw_frame('{"event": "heartbeat"}', session_generation=0)
        assert acct_stream.trigger_reconnect(reason="net_drop", rotate_session=True) is True
        assert acct_stream.session_id is None
        assert acct_stream.is_healthy is False
        acct_stream.mark_reconciled()
        assert acct_stream.is_healthy is True
    finally:
        acct_stream.stop()


def test_bhs_07_stable_fill_cursor_multipage_pagination_position_marks_and_cache_keys() -> None:
    import queue
    from dataclasses import dataclass, field
    from datetime import UTC, datetime
    from decimal import Decimal

    from bt_api_base.contracts.models import BarSnapshot, OrderBookSnapshot

    from bt_api_tradier.feeds.stock import TradierRequestDataStock
    from bt_api_tradier.live_route_driver import TradierLiveRouteDriver
    from bt_api_tradier.manifest import build_manifest

    @dataclass
    class _Cfg:
        account_id: str = "VA00001234"
        environment: str = "sandbox"
        write_enabled: bool = False
        options: dict[str, str] = field(default_factory=dict)

    # 1. Dynamic newest-first `/history` prepending + 2-page `/orders` & `/history` + quotes marks
    history_events: list[dict[str, object]] = [
        {
            "amount": -2245.0,
            "date": "2026-12-09T14:40:01.000Z",
            "type": "trade",
            "trade": {
                "commission": 0.0,
                "description": "APPLE INC",
                "price": 224.50,
                "quantity": 10.0,
                "symbol": "AAPL",
                "trade_type": "equity",
            },
        },
        {
            "amount": -4280.0,
            "date": "2026-12-09T14:30:00.000Z",
            "type": "trade",
            "trade": {
                "commission": 0.0,
                "description": "MICROSOFT CORP",
                "price": 428.00,
                "quantity": 10.0,
                "symbol": "MSFT",
                "trade_type": "equity",
            },
        },
    ]

    def _paginated_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        page = int(req.url.params.get("page", "1"))
        if path.endswith("/history"):
            chunk = history_events[(page - 1) * 2 : page * 2]
            return httpx.Response(200, json={"history": {"event": chunk} if chunk else "null"})
        if path.endswith("/orders"):
            if page == 1:
                return httpx.Response(
                    200,
                    json={
                        "orders": {
                            "order": [
                                {
                                    "id": 8001,
                                    "type": "limit",
                                    "symbol": "AAPL",
                                    "side": "buy",
                                    "quantity": 5.0,
                                    "status": "open",
                                    "duration": "day",
                                    "price": 220.0,
                                    "class": "equity",
                                    "tag": "TAG-P1-1",
                                },
                                {
                                    "id": 8002,
                                    "type": "limit",
                                    "symbol": "MSFT",
                                    "side": "buy",
                                    "quantity": 5.0,
                                    "status": "open",
                                    "duration": "day",
                                    "price": 420.0,
                                    "class": "equity",
                                    "tag": "TAG-P1-2",
                                },
                            ]
                        }
                    },
                )
            if page == 2:
                return httpx.Response(
                    200,
                    json={
                        "orders": {
                            "order": {
                                "id": 8003,
                                "type": "limit",
                                "symbol": "SPY",
                                "side": "buy",
                                "quantity": 5.0,
                                "status": "open",
                                "duration": "gtc",
                                "price": 580.0,
                                "class": "equity",
                                "tag": "TAG-P2-3",
                            }
                        }
                    },
                )
            return httpx.Response(200, json={"orders": "null"})
        if path.endswith("/positions"):
            return httpx.Response(
                200,
                json={
                    "positions": {
                        "position": {
                            "id": 501,
                            "symbol": "AAPL",
                            "quantity": 100.0,
                            "cost_basis": 20000.0,
                            "date_acquired": "2026-12-01T14:30:00.000Z",
                        }
                    }
                },
            )
        if path.endswith("/markets/quotes"):
            return httpx.Response(
                200,
                json={
                    "quotes": {
                        "quote": {
                            "symbol": "AAPL",
                            "last": 225.50,
                            "bid": 225.45,
                            "ask": 225.55,
                            "bidsize": 10,
                            "asksize": 10,
                        }
                    }
                },
            )
        return httpx.Response(404, json={"errors": {"error": "not found"}})

    manifest = build_manifest()
    stk_desc = manifest.routes["TRADIER___STK"]
    feed = TradierRequestDataStock(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="trd-tok-bhs07",
        transport=httpx.MockTransport(_paginated_handler),
    )
    cfg = _Cfg(
        options={
            "orders_page_size": "2",
            "history_page_limit": "2",
            "max_pagination_pages": "4",
            "enrich_position_marks": "true",
        }
    )
    with TradierLiveRouteDriver(
        manifest=manifest, descriptor=stk_desc, route_config=cfg, feed=feed
    ) as drv:
        # Cursor stability: fetch initial 2 fills, record cursor, then prepend a newer fill at
        # index 0 of `/history` (pushing MSFT to page 2!) — incremental fetch MUST return ONLY the
        # 1 new fill without re-emitting historical AAPL or MSFT!
        fills_1, cur_1 = drv.fetch_fills("VA00001234")
        assert [f.symbol for f in fills_1] == ["MSFT", "AAPL"]
        assert cur_1 is not None

        history_events.insert(
            0,
            {
                "amount": -5850.0,
                "date": "2026-12-09T14:55:00.000Z",
                "type": "trade",
                "trade": {
                    "commission": 0.0,
                    "description": "SPDR S&P 500",
                    "price": 585.00,
                    "quantity": 10.0,
                    "symbol": "SPY",
                    "trade_type": "equity",
                },
            },
        )
        fills_2, cur_2 = drv.fetch_fills("VA00001234", cursor=cur_1)
        assert [f.symbol for f in fills_2] == ["SPY"]
        assert cur_2 != cur_1

        # Cold-start multi-page tag lookup on Page 2, then multi-page open orders
        found_p2 = drv.get_order("VA00001234", "SPY", client_order_id="TAG-P2-3")
        assert found_p2 is not None
        assert found_p2.order_id == "8003"
        open_ords = drv.fetch_open_orders("VA00001234")
        assert [o.order_id for o in open_ords] == ["8001", "8002", "8003"]

        # Batch quote mark enrichment on `fetch_positions`
        pos = drv.fetch_positions("VA00001234")
        assert len(pos) == 1
        assert pos[0].mark_price == Decimal("225.50")
        assert pos[0].unrealized_pnl == Decimal("2550.00")

    # 2. Canonical `_bars` cache key (`seed_bars(..., "1min")` -> `get_bars(..., "1m")`)
    # and `seed_orderbook` crossed/non-positive level validation
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=stk_desc,
        route_config=_Cfg(environment="paper"),
    ) as paper_drv:
        b = BarSnapshot(
            route="TRADIER___STK",
            symbol="AAPL",
            timeframe="1m",
            open_time_utc=datetime(2026, 12, 9, 14, 30, tzinfo=UTC),
            open=Decimal("224.0"),
            high=Decimal("225.0"),
            low=Decimal("223.8"),
            close=Decimal("224.6"),
            volume=Decimal("1500"),
        )
        paper_drv.seed_bars("AAPL", "1min", [b])
        assert len(paper_drv.get_bars("AAPL", "1m")) == 1

        with pytest.raises(ContractError):
            paper_drv.seed_orderbook(
                OrderBookSnapshot(
                    route="TRADIER___STK",
                    symbol="AAPL",
                    bids=((Decimal("225.60"), Decimal("100")),),
                    asks=((Decimal("225.50"), Decimal("100")),),
                )
            )
        with pytest.raises(ContractError):
            paper_drv.seed_orderbook(
                OrderBookSnapshot(
                    route="TRADIER___STK",
                    symbol="AAPL",
                    bids=((Decimal("0"), Decimal("100")),),
                    asks=((Decimal("225.50"), Decimal("100")),),
                )
            )


def test_bhs_08_frozen_orderbook_list_getters_subpenny_tick_order_legs_and_calendar_close() -> None:
    from datetime import UTC, date, datetime

    from bt_api_tradier.containers import (
        TradierOrderBookData,
        TradierOrderData,
        TradierPositionData,
        TradierSymbolData,
    )
    from bt_api_tradier.typed_ports import TradierTradingCalendarAdapter
    from tests.conftest import load_golden, load_golden_text

    # 1. `TradierOrderBookData`: getters & `get_all_data()` return `list` BOTH before AND after
    # `freeze()` (even when `get_all_data()` is called for the first time AFTER `freeze()`!)
    ob = TradierOrderBookData(load_golden_text("quotes.json"), "AAPL", "STK", False).init_data()
    ob.freeze()
    assert isinstance(ob.get_bid_price_list(), list)
    assert isinstance(ob.get_ask_price_list(), list)
    assert isinstance(ob.get_bid_volume_list(), list)
    assert isinstance(ob.get_ask_volume_list(), list)
    assert isinstance(ob.get_bid_trade_nums(), list)
    assert isinstance(ob.get_ask_trade_nums(), list)
    ob_dict = ob.get_all_data()
    assert isinstance(ob_dict["bid_price_list"], list)
    assert ob_dict["bid_price_list"] == [pytest.approx(225.40)]

    # 2. Sub-$1.00 SEC Rule 612 `0.0001` tick on `TradierSymbolData`
    sub_sym = TradierSymbolData(
        {"symbol": "PENNY", "type": "stock", "last": 0.4521}, True
    ).init_data()
    assert sub_sym.price_unit == pytest.approx(0.0001)
    assert sub_sym.get_all_data()["price_tick"] == pytest.approx(0.0001)

    # 3. `TradierOrderData.get_legs()` returns a defensive copy even when frozen
    ml = TradierOrderData(
        load_golden("order_actions.json")["multileg_order"], "AAPL", "OPT", True
    ).init_data()
    ml.freeze()
    legs = ml.get_legs()
    assert len(legs) == 2
    legs[0]["side"] = "mutated"
    assert ml.get_legs()[0]["side"] != "mutated"

    # 4. `TradierPositionData` computes `mark_price` & `position_unrealized_pnl` when quote present
    pos = TradierPositionData(
        {
            "positions": {
                "position": {
                    "id": 99,
                    "symbol": "AAPL",
                    "quantity": 10.0,
                    "cost_basis": 2000.0,
                    "mark_price": 225.0,
                }
            }
        },
        "AAPL",
        "STK",
        True,
    ).init_data()
    assert pos.get_mark_price() == pytest.approx(225.0)
    assert pos.get_position_unrealized_pnl() == pytest.approx(250.0)

    # 5. `TradierTradingCalendarAdapter`: bounded LRU + 13:00 ET early-close rollover on 2026-12-24
    feed = build_mock_feed(market_type="STK", environment="sandbox")
    try:
        cal = TradierTradingCalendarAdapter(feed, max_cached_months=4)
        # 2026-12-24 17:30 UTC == 12:30 EST (before 13:00 early close -> 2026-12-24)
        assert cal.resolve_trading_day(
            "XNYS", datetime(2026, 12, 24, 17, 30, tzinfo=UTC)
        ) == date(2026, 12, 24)
        # 2026-12-24 18:15 UTC == 13:15 EST (after 13:00 early close -> rolls to 2026-12-28!)
        assert cal.resolve_trading_day(
            "XNYS", datetime(2026, 12, 24, 18, 15, tzinfo=UTC)
        ) == date(2026, 12, 28)
        for m in range(1, 8):
            cal._load_month(2026, m)
        assert len(cal._month_cache) <= 4
    finally:
        feed.disconnect()


def test_bhs_09_host_env_isolation_async_context_manager_and_error_table_consistency() -> None:
    import asyncio
    import os
    import queue

    from bt_api_tradier.errors import TradierErrorTranslator, classify_tradier_error
    from bt_api_tradier.feeds.stock import TradierRequestDataStock
    from tests.conftest import load_golden

    # 1. Host `TRADIER_*` env vars are isolated automatically by `_isolate_tradier_host_env`
    assert not any(k.startswith("TRADIER_") for k in os.environ)

    # 2. Sync & Async context managers (`with` / `async with` + `async_request`) close cleanly
    with build_mock_feed(market_type="STK", environment="sandbox") as sync_feed:
        clock_resp = sync_feed.get_market_clock()
        assert clock_resp.get_input_data()["clock"]["state"] == "open"
    assert sync_feed.is_closed is True

    quotes_golden = load_golden("quotes.json")

    class _AsyncMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            assert request.headers.get("Authorization") == "Bearer trd-async-tok"
            return httpx.Response(200, json=quotes_golden)

    async def _run_async() -> None:
        async with TradierRequestDataStock(
            queue.Queue(),
            environment="sandbox",
            account_id="VA00001234",
            access_token="trd-async-tok",
            async_transport=_AsyncMockTransport(),
        ) as afeed:
            aresp = await afeed.async_request("get_quotes", params={"symbols": "AAPL"})
            assert "quotes" in aresp.get_input_data()
        assert afeed.is_closed is True

    asyncio.run(_run_async())

    # 3. Bidirectional error-table consistency across all official golden error fixtures
    err_fixtures = load_golden("errors.json")
    assert len(err_fixtures) >= 6
    for key, payload in err_fixtures.items():
        status_code = 504 if "timeout" in key else None
        classified = classify_tradier_error(payload, status_code=status_code)
        unified = TradierErrorTranslator.translate(payload, "TRADIER")
        assert classified is not None, f"classify_tradier_error missed {key}"
        assert unified is not None, f"TradierErrorTranslator missed {key}"
        assert classified.definite_reject != classified.execution_unknown, (
            f"Non-exclusive reject/unknown classification on {key}"
        )


def test_bhs_10_ci_workflow_least_privilege_python_matrix_and_mit_license() -> None:
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    ci_text = (repo_root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "permissions:\n  contents: read" in ci_text
    assert "persist-credentials: false" in ci_text
    for py_ver in ('"3.11"', '"3.12"', '"3.13"'):
        assert py_ver in ci_text

    license_path = repo_root / "LICENSE"
    assert license_path.is_file()
    license_text = license_path.read_text(encoding="utf-8")
    assert "MIT License" in license_text
    assert "Permission is hereby granted, free of charge" in license_text
