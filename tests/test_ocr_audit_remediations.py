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


def test_ocr_02_positive_finite_price_stop_validation_and_occ_strike_guards() -> None:
    from dataclasses import dataclass, field

    import pytest
    from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        InstrumentId,
        InstrumentSpec,
        OrderRequest,
        OrderSide,
        OrderType,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider
    from bt_api_tradier.symbol_codec import format_occ_option_symbol
    from tests.conftest import build_mock_feed

    # 1. `format_occ_option_symbol` rejects bool (`TypeError`) and NaN/Inf/bad text
    with pytest.raises(TypeError):
        format_occ_option_symbol("AAPL", "2026-12-18", "C", True)
    for bad_strike in (Decimal("NaN"), Decimal("Infinity"), Decimal("-10"), "0", "abc"):
        with pytest.raises(AmbiguousInstrumentError):
            format_occ_option_symbol("AAPL", "2026-12-18", "C", bad_strike)

    # 2. REST feed `_fmt_price` rejects <= 0 and non-finite prices before wire I/O
    recorded: list[httpx.Request] = []
    feed = build_mock_feed(market_type="STK", recorded_requests=recorded)
    spec = InstrumentSpec(
        instrument_id=InstrumentId(
            venue="TRADIER",
            market_type="STK",
            canonical_symbol="AAPL",
            native_symbol="AAPL",
        ),
        native_quantity_unit="shares",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("1"),
        min_qty=Decimal("1"),
        contract_multiplier=Decimal("1"),
    )
    writer = TradierDirectWriteProvider(
        feed, route="TRADIER___STK", spec_resolver=lambda _s: spec
    )
    try:
        for bad_px in (Decimal("0"), Decimal("-15.00"), Decimal("NaN"), Decimal("Infinity")):
            with pytest.raises(ContractError):
                feed.place_equity_order(
                    symbol="AAPL", side="buy", quantity=10, order_type="limit", price=bad_px
                )
            with pytest.raises(ContractError):
                feed.modify_order("9100001", order_type="limit", price=bad_px)
        assert recorded == []

        # 3. `TradierDirectWriteProvider._send_amend_order` rejects negative/zero `new_price`
        # and negative/zero/non-finite/missing `new_stop_price` before wire PUT
        def _g(intent_id: str) -> WriteAdmissionGrant:
            nat = writer.reserve_native_identity(account_id="VA00001234")
            return WriteAdmissionGrant(
                intent_id=intent_id,
                route="TRADIER___STK",
                session_generation=writer.current_session_generation(),
                native_identity=nat,
            )

        neg_amend = writer.send_single_write(
            _g("ocr02-neg-px"),
            "amend_order",
            AmendOrderRequest(symbol="AAPL", order_id="9100001", new_price=Decimal("-15.00")),
        )
        assert neg_amend.status == WriteStatus.DEFINITE_REJECT
        assert neg_amend.error_code == "INVALID_ORDER_PRICE"

        neg_stop = writer.send_single_write(
            _g("ocr02-neg-stop"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL",
                order_id="9100001",
                new_price=Decimal("225.00"),
                venue_extensions={"new_order_type": "stop_limit", "new_stop_price": "-10.00"},
            ),
        )
        assert neg_stop.status == WriteStatus.DEFINITE_REJECT
        assert neg_stop.error_code == "INVALID_STOP_PRICE"

        missing_stop = writer.send_single_write(
            _g("ocr02-miss-stop"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL",
                order_id="9100001",
                new_price=Decimal("225.00"),
                venue_extensions={"new_order_type": "stop_limit"},
            ),
        )
        assert missing_stop.status == WriteStatus.DEFINITE_REJECT
        assert missing_stop.error_code == "MISSING_STOP_PRICE"
        assert [r for r in recorded if r.method == "PUT"] == []
    finally:
        feed.disconnect()

    # 4. `local_paper` `_paper_amend_order` also rejects <= 0 `new_price` and `new_stop_price`
    @dataclass
    class _PaperCfg:
        account_id: str = "VA00001234"
        environment: str = "paper"
        write_enabled: bool = True
        options: dict[str, str] = field(default_factory=lambda: {"initial_equity_usd": "10000"})

    manifest = build_manifest()
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=_PaperCfg(),
    ) as pdrv:
        def _pg(intent_id: str) -> WriteAdmissionGrant:
            nat = pdrv.reserve_native_identity(account_id="VA00001234")
            return WriteAdmissionGrant(
                intent_id=intent_id,
                route="TRADIER___STK",
                session_generation=pdrv.current_session_generation(),
                native_identity=nat,
            )

        placed = pdrv.send_single_write(
            _pg("ocr02-p-place"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("200.00"),
            ),
        )
        assert placed.order is not None
        p_neg = pdrv.send_single_write(
            _pg("ocr02-p-neg"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL", order_id=placed.order.order_id, new_price=Decimal("-50.00")
            ),
        )
        assert p_neg.status == WriteStatus.DEFINITE_REJECT
        assert p_neg.error_code == "INVALID_ORDER_PRICE"
        assert pdrv.fetch_balances("VA00001234")[0].locked == Decimal("2000.00")


def test_ocr_03_terminal_order_amend_cancel_guard_and_duplicate_active_coid_rejection() -> None:
    from dataclasses import dataclass, field
    from datetime import UTC, datetime

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        CancelOrderRequest,
        OrderLifecycleStatus,
        OrderRequest,
        OrderSide,
        OrderType,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider
    from tests.conftest import build_mock_feed

    # 1. Remote `TradierDirectWriteProvider`:
    #    - Amending or canceling a `FILLED` order (`9100003`, MSFT) rejects pre-wire with
    #      `ORDER_ALREADY_FILLED` and zero PUT/DELETE transmissions (never regressing to CANCELED!)
    #    - Duplicate active `client_order_id` rejects pre-wire with `DUPLICATE_CLIENT_ORDER_ID`
    recorded: list[httpx.Request] = []
    feed = build_mock_feed(market_type="STK", recorded_requests=recorded)
    writer = TradierDirectWriteProvider(feed, route="TRADIER___STK")
    try:
        def _wg(intent_id: str, coid: str | None = None) -> WriteAdmissionGrant:
            nat = writer.reserve_native_identity(account_id="VA00001234", client_order_id=coid)
            return WriteAdmissionGrant(
                intent_id=intent_id,
                route="TRADIER___STK",
                session_generation=writer.current_session_generation(),
                native_identity=nat,
            )

        amend_filled = writer.send_single_write(
            _wg("ocr03-amend-filled"),
            "amend_order",
            AmendOrderRequest(symbol="MSFT", order_id="9100003", new_price=Decimal("430.00")),
        )
        assert amend_filled.status == WriteStatus.DEFINITE_REJECT
        assert amend_filled.error_code == "ORDER_ALREADY_FILLED"

        cancel_filled = writer.send_single_write(
            _wg("ocr03-cancel-filled"),
            "cancel_order",
            CancelOrderRequest(symbol="MSFT", order_id="9100003"),
        )
        assert cancel_filled.status == WriteStatus.DEFINITE_REJECT
        assert cancel_filled.error_code == "ORDER_ALREADY_FILLED"
        assert [r for r in recorded if r.method in {"PUT", "DELETE"}] == []

        first_place = writer.send_single_write(
            _wg("ocr03-place-1", coid="DUP-COID-01"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("220.00"),
                client_order_id="DUP-COID-01",
            ),
        )
        assert first_place.status == WriteStatus.SENT

        dup_place = writer.send_single_write(
            _wg("ocr03-place-2", coid="DUP-COID-01"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("221.00"),
                client_order_id="DUP-COID-01",
            ),
        )
        assert dup_place.status == WriteStatus.DEFINITE_REJECT
        assert dup_place.error_code == "DUPLICATE_CLIENT_ORDER_ID"

        # Canceling the active order transitions it to CANCELED, and a second cancel rejects
        # `ORDER_ALREADY_CANCELED` without another DELETE wire call!
        ok_cancel = writer.send_single_write(
            _wg("ocr03-cancel-1"),
            "cancel_order",
            CancelOrderRequest(symbol="AAPL", client_order_id="DUP-COID-01"),
        )
        assert ok_cancel.status == WriteStatus.SENT
        del_count = len([r for r in recorded if r.method == "DELETE"])
        assert del_count == 1

        dup_cancel = writer.send_single_write(
            _wg("ocr03-cancel-2"),
            "cancel_order",
            CancelOrderRequest(symbol="AAPL", client_order_id="DUP-COID-01"),
        )
        assert dup_cancel.status == WriteStatus.DEFINITE_REJECT
        assert dup_cancel.error_code == "ORDER_ALREADY_CANCELED"
        assert len([r for r in recorded if r.method == "DELETE"]) == 1
    finally:
        feed.disconnect()

    # 2. `local_paper`: duplicate active `client_order_id` rejected & `EXPIRED`/`REJECTED` orders
    #    protected from `_paper_cancel_order` status overwrite
    @dataclass
    class _PCfg:
        account_id: str = "VA00001234"
        environment: str = "paper"
        write_enabled: bool = True
        options: dict[str, str] = field(default_factory=lambda: {"initial_equity_usd": "20000"})

    manifest = build_manifest()
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=_PCfg(),
    ) as pdrv:
        def _pg(intent_id: str, coid: str | None = None) -> WriteAdmissionGrant:
            nat = pdrv.reserve_native_identity(account_id="VA00001234", client_order_id=coid)
            return WriteAdmissionGrant(
                intent_id=intent_id,
                route="TRADIER___STK",
                session_generation=pdrv.current_session_generation(),
                native_identity=nat,
            )

        p1 = pdrv.send_single_write(
            _pg("ocr03-p1", coid="P-DUP-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("200.00"),
                client_order_id="P-DUP-1",
            ),
        )
        assert p1.status == WriteStatus.SENT
        assert p1.order is not None

        p2 = pdrv.send_single_write(
            _pg("ocr03-p2", coid="P-DUP-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("201.00"),
                client_order_id="P-DUP-1",
            ),
        )
        assert p2.status == WriteStatus.DEFINITE_REJECT
        assert p2.error_code == "DUPLICATE_CLIENT_ORDER_ID"
        found_p = pdrv.get_order("VA00001234", "AAPL", client_order_id="P-DUP-1")
        assert found_p is not None and found_p.order_id == p1.order.order_id

        # Seed an EXPIRED paper order and confirm `_paper_cancel_order` rejects without mutating it
        expired_snap = OrderSnapshot(
            route="TRADIER___STK",
            account_id="VA00001234",
            symbol="AAPL",
            order_id="PAPER-EXPIRED-1",
            client_order_id="P-EXP-1",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            status=OrderLifecycleStatus.EXPIRED,
            quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            quantity_unit="shares",
            price=Decimal("190.00"),
            updated_at_utc=datetime.now(UTC),
        )
        pdrv._paper_orders["PAPER-EXPIRED-1"] = expired_snap
        exp_cancel = pdrv.send_single_write(
            _pg("ocr03-p-exp-cancel"),
            "cancel_order",
            CancelOrderRequest(symbol="AAPL", order_id="PAPER-EXPIRED-1"),
        )
        assert exp_cancel.status == WriteStatus.DEFINITE_REJECT
        assert exp_cancel.error_code == "ORDER_NOT_MODIFIABLE"
        assert pdrv._paper_orders["PAPER-EXPIRED-1"].status == OrderLifecycleStatus.EXPIRED


def test_ocr_04_release_workflow_permissions_quality_gate_and_artifact_handoff() -> None:
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    rel_text = (repo_root / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")

    # 1. Top-level least-privilege permission & credential hygiene
    assert "permissions:\n  contents: read" in rel_text
    assert "persist-credentials: false" in rel_text

    # 2. Pre-release quality gate runs ruff, mypy, pytest, and single build
    assert "verify-and-build:" in rel_text
    assert "ruff check src tests" in rel_text
    assert "mypy --config-file pyproject.toml src/bt_api_tradier tests" in rel_text
    assert "pytest -W error::ResourceWarning tests" in rel_text
    assert rel_text.count("python -m build") == 1
    assert "actions/upload-artifact@v4" in rel_text

    # 3. `pypi-publish` uses `download-artifact@v4` and NEVER runs `actions/checkout` under
    #    `id-token: write` without `contents: read` (which previously caused HTTP 403!)
    pypi_section = rel_text.split("pypi-publish:", 1)[1]
    assert "id-token: write" in pypi_section
    assert "actions/download-artifact@v4" in pypi_section
    assert "actions/checkout" not in pypi_section


def test_ocr_05_lru_tag_eviction_cleanup_and_bounded_driver_paper_caches() -> None:
    from datetime import UTC, datetime

    from bt_api_base.contracts.models import (
        BarSnapshot,
        FillSnapshot,
        OrderLifecycleStatus,
        OrderSide,
        OrderType,
    )

    from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider
    from tests.conftest import build_mock_feed

    # 1. `TradierDirectWriteProvider._record_tracked_order` evicts `_order_id_by_tag` in lockstep
    #    with `_coid_by_order_id`, while preserving active (`OPEN`) orders over terminal ones!
    feed = build_mock_feed(market_type="STK")
    writer = TradierDirectWriteProvider(feed, route="TRADIER___STK", max_tracked_orders=16)
    try:
        active_snap = project_tradier_order_snapshot(
            {"order": {"id": 900, "status": "open", "symbol": "AAPL", "tag": "TAG-ACTIVE"}},
            route="TRADIER___STK",
            account_id="VA00001234",
            codec=TradierSymbolCodec("STK"),
            symbol_fallback="AAPL",
        )
        writer._record_tracked_order(
            oid_str="900",
            coid_str="COID-ACTIVE",
            tag_str="TAG-ACTIVE",
            snap=active_snap,
            strategy_id=None,
        )
        for idx in range(30):
            term_snap = project_tradier_order_snapshot(
                {
                    "order": {
                        "id": 1000 + idx,
                        "status": "canceled",
                        "symbol": "AAPL",
                        "tag": f"TAG-{idx}",
                    }
                },
                route="TRADIER___STK",
                account_id="VA00001234",
                codec=TradierSymbolCodec("STK"),
                symbol_fallback="AAPL",
            )
            writer._record_tracked_order(
                oid_str=str(1000 + idx),
                coid_str=f"COID-{idx}",
                tag_str=f"TAG-{idx}",
                snap=term_snap,
                strategy_id=None,
            )

        assert len(writer._coid_by_order_id) == 16
        assert len(writer._order_id_by_tag) == 16
        # Active order 900 is retained; oldest terminal TAG-0..TAG-14 are evicted cleanly!
        assert writer.lookup_venue_order_id("TAG-ACTIVE", account_id="VA00001234") == "900"
        assert writer.lookup_venue_order_id("TAG-0", account_id="VA00001234") is None
        assert writer.lookup_venue_order_id("TAG-29", account_id="VA00001234") == "1029"
    finally:
        feed.disconnect()

    # 2. `TradierLiveRouteDriver._bars` LRU cap (`<= 512`) and `_prune_paper_history_locked`
    manifest = build_manifest()
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
    ) as pdrv:
        sample_bar = BarSnapshot(
            route="TRADIER___STK",
            symbol="AAPL",
            timeframe="1d",
            open_time_utc=datetime(2026, 12, 9, 0, 0, tzinfo=UTC),
            open=Decimal("220"),
            high=Decimal("225"),
            low=Decimal("219"),
            close=Decimal("224"),
            volume=Decimal("1000"),
        )
        for i in range(530):
            pdrv.seed_bars(f"S{i:04d}", "1d", [sample_bar])
        assert len(pdrv._bars) == 512

        # Paper history prunes terminal orders/fills while preserving active orders
        now_utc = datetime.now(UTC)
        pdrv._paper_orders["P-OPEN"] = OrderSnapshot(
            route="TRADIER___STK",
            account_id="VA00001234",
            symbol="AAPL",
            order_id="P-OPEN",
            client_order_id="C-OPEN",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            status=OrderLifecycleStatus.OPEN,
            quantity=Decimal("10"),
            filled_quantity=Decimal("0"),
            quantity_unit="shares",
            price=Decimal("200"),
            updated_at_utc=now_utc,
        )
        pdrv._paper_order_id_by_coid[("VA00001234", "C-OPEN")] = "P-OPEN"
        for i in range(25):
            oid = f"P-DONE-{i}"
            coid = f"C-DONE-{i}"
            pdrv._paper_orders[oid] = OrderSnapshot(
                route="TRADIER___STK",
                account_id="VA00001234",
                symbol="AAPL",
                order_id=oid,
                client_order_id=coid,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                status=OrderLifecycleStatus.FILLED,
                quantity=Decimal("1"),
                filled_quantity=Decimal("1"),
                quantity_unit="shares",
                updated_at_utc=now_utc,
            )
            pdrv._paper_order_id_by_coid[("VA00001234", coid)] = oid
            pdrv._paper_fills.append(
                FillSnapshot(
                    route="TRADIER___STK",
                    account_id="VA00001234",
                    symbol="AAPL",
                    fill_id=f"F-{i}",
                    order_id=oid,
                    client_order_id=coid,
                    side=OrderSide.BUY,
                    price=Decimal("200"),
                    quantity=Decimal("1"),
                    quantity_unit="shares",
                    fee=Decimal("0"),
                    fee_currency="USD",
                    occurred_at_utc=now_utc,
                )
            )
        pdrv._prune_paper_history_locked(max_orders=10, max_fills=10)
        assert len(pdrv._paper_orders) == 10
        assert "P-OPEN" in pdrv._paper_orders
        assert ("VA00001234", "C-DONE-0") not in pdrv._paper_order_id_by_coid
        assert len(pdrv._paper_fills) == 10


def test_ocr_06_ws_frame_caps_utf8_guard_cross_route_attribution_unsubscribe_and_ctx() -> None:
    import json

    import pytest
    from bt_api_base.contracts.errors import MalformedPayloadError

    from bt_api_tradier.websocket import TradierMarketStream, split_newline_json_frames

    # 1. Invalid UTF-8 bytes and oversized frames raise `MalformedPayloadError`
    with pytest.raises(MalformedPayloadError, match="Invalid UTF-8"):
        split_newline_json_frames(b"\xff\xfe\xfd")
    with pytest.raises(MalformedPayloadError, match="exceeds 64 bytes"):
        split_newline_json_frames('{"symbol": "' + ("A" * 128) + '"}', max_frame_bytes=64)

    # 2. `TradierMarketStream` context manager + dynamic `unsubscribe` resending live symbol list
    sent_payloads: list[str] = []
    closed_flags: list[bool] = []

    class _Conn:
        def send(self, text: str) -> None:
            sent_payloads.append(text)

        def close(self) -> None:
            closed_flags.append(True)

    with TradierMarketStream(
        route="TRADIER___STK",
        environment="live",
        session_id="mkt-ocr06",
        ws_connector=lambda _u: _Conn(),
    ) as mkt_ws:
        mkt_ws.start()
        mkt_ws.subscribe(["AAPL", "SPY", "BRK/B"])
        assert json.loads(sent_payloads[-1])["symbols"] == ["AAPL", "SPY", "BRK.B"]
        removed = mkt_ws.unsubscribe(["SPY"])
        assert removed == ("SPY",)
        assert json.loads(sent_payloads[-1])["symbols"] == ["AAPL", "BRK.B"]
    assert closed_flags == [True]

    # 3. `TradierAccountStream` context manager + cross-route equity/option attribution & padded OCC
    with TradierAccountStream(
        route="TRADIER___OPT",
        account_id="VA00001234",
        environment="live",
        session_id="acct-ocr06",
        ws_connector=lambda _u: _Conn(),
    ) as acct_ws:
        acct_ws.start()
        eq_evs = acct_ws.ingest_raw_frame(
            '{"event":"order","id":801,"symbol":"BRK/B","option_symbol":"null",'
            '"side":"buy","quantity":5,"status":"open"}'
        )
        assert len(eq_evs) == 1
        eq_snap = eq_evs[0].payload
        assert isinstance(eq_snap, OrderSnapshot)
        assert eq_snap.route == "TRADIER___STK"
        assert eq_snap.symbol == "BRK.B"
        assert eq_snap.quantity_unit == "shares"

        opt_evs = acct_ws.ingest_raw_frame(
            '{"event":"order","id":802,"symbol":"AAPL","option_symbol":"AAPL  261218C00200000",'
            '"side":"buy_to_open","quantity":2,"status":"open"}'
        )
        assert len(opt_evs) == 1
        opt_snap = opt_evs[0].payload
        assert isinstance(opt_snap, OrderSnapshot)
        assert opt_snap.route == "TRADIER___OPT"
        assert opt_snap.symbol == "AAPL261218C00200000"
        assert opt_snap.quantity_unit == "contracts"
    assert len(closed_flags) == 2


def test_ocr_07_paper_option_meta_fence_canonical_mark_enrichment_and_adjusted_multiplier() -> None:
    from dataclasses import dataclass, field

    import pytest
    from bt_api_base.contracts.errors import CapabilityNotSupportedError

    from bt_api_tradier.feeds.option import TradierRequestDataOption

    manifest = build_manifest()

    # 1. `local_paper` fails closed with `CapabilityNotSupportedError` on option metadata helpers
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___OPT"],
    ) as paper_opt_drv:
        with pytest.raises(CapabilityNotSupportedError):
            paper_opt_drv.get_option_expirations("AAPL")
        with pytest.raises(CapabilityNotSupportedError):
            paper_opt_drv.get_option_strikes("AAPL", "2026-12-18")

    # 2. `BRK/B` quote matches `BRK.B` canonical position during `enrich_position_marks`
    @dataclass
    class _Cfg:
        account_id: str = "VA00001234"
        environment: str = "sandbox"
        write_enabled: bool = False
        options: dict[str, str] = field(
            default_factory=lambda: {"enrich_position_marks": "true"}
        )

    def _stk_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/positions"):
            return httpx.Response(
                200,
                json={
                    "positions": {
                        "position": {
                            "id": 701,
                            "symbol": "BRK/B",
                            "quantity": 10.0,
                            "cost_basis": 4000.0,
                        }
                    }
                },
            )
        return httpx.Response(
            200,
            json={"quotes": {"quote": {"symbol": "BRK/B", "last": 450.0, "bid": 449.5}}},
        )

    stk_feed = TradierRequestDataStock(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="tok-ocr07-stk",
        transport=httpx.MockTransport(_stk_handler),
    )
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=_Cfg(),
        feed=stk_feed,
    ) as stk_drv:
        pos_list = stk_drv.fetch_positions("VA00001234")
        assert len(pos_list) == 1
        assert pos_list[0].symbol == "BRK.B"
        assert pos_list[0].mark_price == Decimal("450.0")
        assert pos_list[0].unrealized_pnl == Decimal("500.00")

    # 3. Adjusted option deliverable `contract_size=150` honored in driver & `TradierPositionData`
    adj_row = {
        "id": 702,
        "symbol": "AAPL261218C00200000",
        "quantity": 2.0,
        "cost_basis": 3000.0,
        "contract_size": 150,
        "mark_price": 12.0,
    }
    pos_c = TradierPositionData(
        {"positions": {"position": adj_row}}, "AAPL261218C00200000", "OPT", True
    ).init_data()
    # 3000 / (2 * 150) = 10.00 avg_price; (12.0 - 10.0) * 2 * 150 = 600.0 unrealized_pnl
    assert pos_c.get_avg_price() == pytest.approx(10.0)
    assert pos_c.get_position_unrealized_pnl() == pytest.approx(600.0)

    def _opt_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/positions"):
            return httpx.Response(200, json={"positions": {"position": adj_row}})
        return httpx.Response(
            200,
            json={
                "quotes": {
                    "quote": {"symbol": "AAPL  261218C00200000", "type": "option", "last": 12.0}
                }
            },
        )

    opt_feed = TradierRequestDataOption(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="tok-ocr07-opt",
        transport=httpx.MockTransport(_opt_handler),
    )
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___OPT"],
        route_config=_Cfg(),
        feed=opt_feed,
    ) as opt_drv:
        opt_pos = opt_drv.fetch_positions("VA00001234")
        assert len(opt_pos) == 1
        assert opt_pos[0].avg_entry_price == Decimal("10")
        assert opt_pos[0].mark_price == Decimal("12.0")
        assert opt_pos[0].unrealized_pnl == Decimal("600.00")


def test_ocr_08_async_rest_feed_high_level_endpoint_parity() -> None:
    import asyncio

    import pytest
    from bt_api_base.containers.orders.order import OrderStatus
    from bt_api_base.contracts.errors import CapabilityNotSupportedError

    from tests.conftest import build_tradier_mock_transport

    sync_mock = build_tradier_mock_transport()

    class _DelegatingAsyncTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            return sync_mock.handle_request(request)

    async def _exercise_async_endpoints() -> None:
        async with TradierRequestDataStock(
            queue.Queue(),
            environment="sandbox",
            account_id="VA00001234",
            access_token="trd-ocr08-async-tok",
            async_transport=_DelegatingAsyncTransport(),
        ) as afeed:
            prof = (await afeed.async_get_user_profile()).get_data()[0]
            assert prof.get_account_id() == "VA00001234"

            bal = (await afeed.async_get_balance()).get_data()[0]
            assert bal.get_available_margin() == pytest.approx(176001.00)

            acct = (await afeed.async_get_account()).get_data()[0]
            assert acct.get_total_margin() == pytest.approx(128450.75)

            positions = (await afeed.async_get_positions(symbol="AAPL")).get_data()
            assert len(positions) == 1
            assert positions[0].get_avg_price() == pytest.approx(218.50)

            orders = (await afeed.async_get_orders()).get_data()
            assert len(orders) == 3
            open_ords = (await afeed.async_get_open_orders("AAPL")).get_data()
            assert len(open_ords) == 2
            single = (await afeed.async_query_order("AAPL", "9100001")).get_data()[0]
            assert single.get_order_id() == "9100001"

            tick = (await afeed.async_get_tick("AAPL")).get_data()[0]
            assert tick.get_last_price() == pytest.approx(225.45)
            post_q = (await afeed.async_post_quotes(["AAPL"])).get_data()
            assert len(post_q) == 1
            depth = (await afeed.async_get_depth("AAPL")).get_data()[0]
            assert depth.get_bid_price_list() == [pytest.approx(225.40)]
            bars_1m = (await afeed.async_get_kline("AAPL", "1m", count=2)).get_data()
            assert len(bars_1m) == 2
            bars_1d = (await afeed.async_get_kline("AAPL", "1d", count=2)).get_data()
            assert len(bars_1d) == 2
            chains = (await afeed.async_get_option_chains("AAPL", "2026-12-18")).get_data()
            assert len(chains) == 2
            clock = (await afeed.async_get_market_clock()).get_input_data()
            assert clock["clock"]["state"] == "open"

            placed_eq = (
                await afeed.async_place_equity_order(
                    symbol="AAPL",
                    side="buy",
                    quantity=10,
                    order_type="limit",
                    price=Decimal("224.50"),
                )
            ).get_data()[0]
            assert placed_eq.get_order_status() == OrderStatus.SUBMITTED

            placed_opt = (
                await afeed.async_place_option_order(
                    option_symbol="AAPL261218C00200000",
                    side="buy_to_open",
                    quantity=1,
                    order_type="limit",
                    price=Decimal("31.80"),
                )
            ).get_data()[0]
            assert placed_opt.get_order_status() == OrderStatus.SUBMITTED

            with pytest.raises(CapabilityNotSupportedError):
                await afeed.async_modify_order(
                    "9100099", order_type="limit", price=Decimal("225.00"), quantity=20
                )
            mod = (
                await afeed.async_modify_order(
                    "9100099", order_type="limit", price=Decimal("225.00")
                )
            ).get_data()[0]
            assert mod.get_order_id() == "9100099"

            canc = (await afeed.async_cancel_order("AAPL", "9100099")).get_data()[0]
            assert canc.get_order_status() == OrderStatus.CANCELED

    asyncio.run(_exercise_async_endpoints())


def test_ocr_09_pep562_lazy_exports_avoid_eager_heavy_imports() -> None:
    import os
    import subprocess
    import sys

    import pytest

    import bt_api_tradier

    assert len(bt_api_tradier.__all__) == 47
    assert set(bt_api_tradier.__all__) == set(bt_api_tradier._EXPORT_MAP) | {"__version__"}
    assert set(bt_api_tradier.__all__).issubset(set(dir(bt_api_tradier)))
    with pytest.raises(AttributeError, match="has no attribute 'NonExistentTradierSymbol'"):
        _ = bt_api_tradier.NonExistentTradierSymbol  # type: ignore[attr-defined]

    probe_code = """
import sys
import bt_api_tradier

assert bt_api_tradier.__version__ == "1.0.0"
for heavy_mod in (
    "bt_api_tradier.feeds.request_base",
    "bt_api_tradier.live_route_driver",
    "bt_api_tradier.direct_write_provider",
    "bt_api_tradier.websocket",
    "bt_api_tradier.containers",
):
    assert heavy_mod not in sys.modules, f"{heavy_mod} eagerly imported!"

assert len(bt_api_tradier.__all__) == 47
assert set(bt_api_tradier.__all__).issubset(set(dir(bt_api_tradier)))
for export_name in bt_api_tradier.__all__:
    resolved = getattr(bt_api_tradier, export_name)
    assert resolved is not None, f"{export_name} resolved to None"
    assert getattr(bt_api_tradier, export_name) is resolved
"""
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", probe_code],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ.copy(),
    )
    assert proc.returncode == 0


def test_ocr_10_readme_python_code_blocks_parse_and_reference_valid_exports() -> None:
    import ast
    import re
    from pathlib import Path

    import bt_api_tradier

    repo_root = Path(__file__).resolve().parents[1]
    readme_text = (repo_root / "README.md").read_text(encoding="utf-8")

    # Verify environment separation domains & rate limits are documented explicitly
    assert "https://api.tradier.com/v1" in readme_text
    assert "https://sandbox.tradier.com/v1" in readme_text
    assert "120 req/min" in readme_text
    assert "60 req/min" in readme_text

    py_blocks = re.findall(r"```python\n(.*?)```", readme_text, flags=re.DOTALL)
    assert len(py_blocks) >= 4

    exported_names = set(bt_api_tradier.__all__)
    referenced_exports: set[str] = set()
    for block in py_blocks:
        tree = ast.parse(block)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "bt_api_tradier":
                for alias in node.names:
                    assert alias.name in exported_names, (
                        f"README imports {alias.name!r} not in bt_api_tradier.__all__"
                    )
                    referenced_exports.add(alias.name)
                    assert getattr(bt_api_tradier, alias.name) is not None

    assert {
        "build_manifest",
        "TradierLiveRouteDriver",
        "TradierRequestDataStock",
        "TradierRequestDataOption",
        "TradierMarketStream",
        "TradierAccountStream",
        "format_occ_option_symbol",
    }.issubset(referenced_exports)







