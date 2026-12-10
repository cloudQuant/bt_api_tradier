"""Tests for `TradierLiveRouteDriver` (11+ methods), 7 typed ports, 3 backends, and L2 `BtApi`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_tradier.live_route_driver import TradierLiveRouteDriver
from bt_api_tradier.manifest import build_manifest
from bt_api_tradier.typed_ports import (
    create_tradier_account_session_port,
    create_tradier_identity_assurance_port,
    create_tradier_market_session_port,
    create_tradier_order_position_evidence_port,
    create_tradier_trading_calendar_port,
)
from tests.conftest import build_mock_feed


@dataclass
class _StubRouteConfig:
    account_id: str = "VA00001234"
    environment: str = "sandbox"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def _driver_grant(
    driver: TradierLiveRouteDriver,
    *,
    intent_id: str,
    account_id: str = "VA00001234",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = driver.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route=driver.descriptor.route_key,
        session_generation=driver.current_session_generation(),
        native_identity=native,
    )


def test_sandbox_stk_and_opt_route_drivers_11_plus_methods_and_7_typed_ports() -> None:
    manifest = build_manifest()

    # --- A. Equity Route (`TRADIER___STK`) on `venue_sandbox` (`sandbox.tradier.com/v1`) ---
    stk_feed = build_mock_feed(market_type="STK", environment="sandbox")
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=_StubRouteConfig(environment="sandbox", write_enabled=True),
        feed=stk_feed,
    ) as stk_drv:
        assert stk_drv.active_backend == "venue_sandbox"
        assert stk_drv.export_hot_state()["rest_base_url"] == "https://sandbox.tradier.com/v1"

        # 1. get_instrument_spec
        spec = stk_drv.get_instrument_spec("AAPL", force_refresh=True)
        assert spec.native_quantity_unit == "shares"
        assert spec.tick_size == Decimal("0.01")

        # 2. get_ticker (`bidsize=12` lots * 100 = 1200 shares)
        tk = stk_drv.get_ticker("AAPL")
        assert tk.last_price == Decimal("225.45")
        assert tk.bid_price == Decimal("225.40")
        assert tk.ask_price == Decimal("225.50")
        assert tk.bid_size == Decimal("1200")

        # 3. get_orderbook (Level-1 Top-of-Book NBBO)
        ob = stk_drv.get_orderbook("AAPL", depth=5)
        assert len(ob.bids) == 1
        assert ob.bids[0] == (Decimal("225.40"), Decimal("1200"))

        # 4. get_bars (`1m` -> `/markets/timesales`, `1d` -> `/markets/history`)
        bars_1m = stk_drv.get_bars("AAPL", "1m", limit=2)
        assert len(bars_1m) == 2
        assert bars_1m[0].open == Decimal("224.10")
        bars_1d = stk_drv.get_bars("AAPL", "1d", limit=2)
        assert len(bars_1d) == 2
        assert bars_1d[-1].close == Decimal("225.45")

        # 5. fetch_balances & 6. get_account_summary
        bals = stk_drv.fetch_balances("VA00001234")
        assert len(bals) == 1
        assert bals[0].currency == "USD"
        assert bals[0].available == Decimal("176001.00")
        summary = stk_drv.get_account_summary("VA00001234")
        assert summary.equity == Decimal("128450.75")
        assert summary.available_margin == Decimal("176001.00")

        # 7. fetch_positions (filters strictly to STK positions: `AAPL`, excluding OCC option)
        positions = stk_drv.fetch_positions("VA00001234")
        assert len(positions) == 1
        assert positions[0].symbol == "AAPL"
        assert positions[0].quantity == Decimal("100")
        assert positions[0].avg_entry_price == Decimal("218.50")

        # 8. fetch_open_orders (filters active STK orders: `9100001`)
        open_ords = stk_drv.fetch_open_orders("VA00001234")
        assert len(open_ords) == 1
        assert open_ords[0].order_id == "9100001"
        assert open_ords[0].client_order_id == "TRD-STK-0001"

        # 9. fetch_fills (`GET /accounts/{id}/history?type=trade,option` + monotonic cursor)
        fills, cur = stk_drv.fetch_fills("VA00001234")
        assert len(fills) == 1
        assert fills[0].symbol == "AAPL"
        assert fills[0].price == Decimal("224.50")
        assert stk_drv.fetch_fills("VA00001234", cursor=cur)[0] == ()

        # 10. get_order (by `order_id` and by `tag` / `client_order_id`)
        ord_by_id = stk_drv.get_order("VA00001234", "AAPL", order_id="9100001")
        assert ord_by_id is not None
        assert ord_by_id.client_order_id == "TRD-STK-0001"
        ord_by_tag = stk_drv.get_order("VA00001234", "MSFT", client_order_id="TRD-STK-0003")
        assert ord_by_tag is not None
        assert ord_by_tag.status == OrderLifecycleStatus.FILLED

        # 11. subscribe_symbols_batch, export_hot_state, raw_target
        assert stk_drv.subscribe_symbols_batch(["AAPL", "SPY"]) == ("AAPL", "SPY")
        assert stk_drv.raw_target() is stk_feed

        # Verify all 7 typed ports before driver closes feed
        acct_port = create_tradier_account_session_port(stk_feed)
        assert acct_port.verify_once() is True
        assert acct_port.is_ready() is True
        assert acct_port.refresh_and_bump() is True
        assert acct_port.session_generation() == 2

        mkt_port = create_tradier_market_session_port(stk_feed)
        assert mkt_port.is_market_ready() is True

        id_port = create_tradier_identity_assurance_port(stk_feed, account_id="VA00001234")
        assert id_port.verify_account_identity("VA00001234", "sandbox") is True
        # Environment mismatch (`live` expected on a `sandbox` feed) MUST fail closed!
        assert id_port.verify_account_identity("VA00001234", "live") is False
        assert id_port.verify_account_identity("UNKNOWN999", "sandbox") is False

        ev_port = create_tradier_order_position_evidence_port(stk_feed, account_id="VA00001234")
        assert ev_port.has_authoritative_cut("VA00001234") is True

        cal_port = create_tradier_trading_calendar_port(stk_feed)
        assert cal_port.is_trading_day("XNYS", date(2026, 12, 24)) is True
        assert cal_port.is_trading_day("XNYS", date(2026, 12, 25)) is False
        assert cal_port.next_trading_day("XNYS", date(2026, 12, 24)) == date(2026, 12, 28)

    # --- B. Options Route (`TRADIER___OPT`) with ORATS Greeks & 100x contract multiplier ---
    opt_feed = build_mock_feed(market_type="OPT", environment="sandbox")
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___OPT"],
        route_config=_StubRouteConfig(environment="sandbox", write_enabled=True),
        feed=opt_feed,
    ) as opt_drv:
        chains = opt_drv.get_option_chains("AAPL", "2026-12-18", greeks=True)
        assert len(chains) == 2
        assert chains[0].symbol_name == "AAPL261218C00200000"
        assert chains[0].delta == pytest.approx(0.8142)

        opt_spec = opt_drv.get_instrument_spec("AAPL261218C00200000")
        assert opt_spec.native_quantity_unit == "contracts"
        assert opt_spec.contract_multiplier == Decimal("100")

        opt_bals = opt_drv.fetch_balances("VA00001234")
        assert opt_bals[0].available == Decimal("88000.50")  # option_buying_power

        opt_pos = opt_drv.fetch_positions("VA00001234")
        assert len(opt_pos) == 1
        assert opt_pos[0].symbol == "AAPL261218C00200000"
        assert opt_pos[0].position_side == "SHORT"
        assert opt_pos[0].quantity == Decimal("5")
        assert opt_pos[0].avg_entry_price == Decimal("4.90")

        opt_open = opt_drv.fetch_open_orders("VA00001234")
        assert len(opt_open) == 1
        assert opt_open[0].order_id == "9100002"
        assert opt_open[0].status == OrderLifecycleStatus.PARTIALLY_FILLED

        opt_fills, _ = opt_drv.fetch_fills("VA00001234")
        assert len(opt_fills) == 1
        assert opt_fills[0].symbol == "AAPL261218C00200000"
        assert opt_fills[0].fee == Decimal("0.65")


def test_live_vs_sandbox_vs_local_paper_fences() -> None:
    manifest = build_manifest()
    stk_desc = manifest.routes["TRADIER___STK"]
    opt_desc = manifest.routes["TRADIER___OPT"]

    # 1. Live production writes without `allow_production_write='true'` MUST fail closed
    with pytest.raises(ContractError, match="allow_production_write"):
        TradierLiveRouteDriver(
            manifest=manifest,
            descriptor=stk_desc,
            route_config=_StubRouteConfig(environment="live", write_enabled=True),
        )

    # 2. Environment/backend cross-wiring MUST fail closed
    with pytest.raises(ContractError, match="requires environment='live'"):
        TradierLiveRouteDriver(
            manifest=manifest,
            descriptor=stk_desc,
            route_config=_StubRouteConfig(
                environment="sandbox",
                options={"execution_backend": "venue_live"},
            ),
        )
    with pytest.raises(ContractError, match="requires environment='paper'"):
        TradierLiveRouteDriver(
            manifest=manifest,
            descriptor=stk_desc,
            route_config=_StubRouteConfig(
                environment="sandbox",
                options={"execution_backend": "local_paper"},
            ),
        )

    # 3. Isolated `local_paper` on `TRADIER___OPT` (`100` multiplier notional & Change Order rules)
    with TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=opt_desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_usd": "50000"},
        ),
    ) as paper_opt:
        assert paper_opt.active_backend == "local_paper"
        bal0 = paper_opt.fetch_balances("VA00001234")[0]
        assert bal0.venue_extensions["simulated"] is True
        assert bal0.available == Decimal("50000")

        paper_opt.seed_ticker(
            TickerSnapshot(
                route="TRADIER___OPT",
                symbol="AAPL261218C00200000",
                last_price=Decimal("32.00"),
                bid_price=Decimal("31.90"),
                ask_price=Decimal("32.10"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # Buy 2 contracts @ $30.00 (< $32.10 ask) locks 2 * $30.00 * 100 = $6,000.00 and stays OPEN
        out1 = paper_opt.send_single_write(
            _driver_grant(paper_opt, intent_id="p-opt-1", client_order_id="P-OPT-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL261218C00200000",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("2"),
                quantity_unit="contracts",
                price=Decimal("30.00"),
                client_order_id="P-OPT-1",
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        assert out1.order.status == OrderLifecycleStatus.OPEN
        assert paper_opt.fetch_balances("VA00001234")[0].locked == Decimal("6000.00")

        # Amending quantity in `local_paper` enforces the exact same Tradier Change Order rule!
        rej_qty = paper_opt.send_single_write(
            _driver_grant(paper_opt, intent_id="p-opt-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL261218C00200000",
                client_order_id="P-OPT-1",
                new_quantity=Decimal("3"),
                quantity_unit="contracts",
            ),
        )
        assert rej_qty.status == WriteStatus.DEFINITE_REJECT
        assert rej_qty.error_code == "AMEND_QUANTITY_UNSUPPORTED"

        # Amending price to $31.00 locks $6,200.00
        ok_amend = paper_opt.send_single_write(
            _driver_grant(paper_opt, intent_id="p-opt-3"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL261218C00200000",
                client_order_id="P-OPT-1",
                new_price=Decimal("31.00"),
            ),
        )
        assert ok_amend.status == WriteStatus.SENT
        assert paper_opt.fetch_balances("VA00001234")[0].locked == Decimal("6200.00")

        # Crossing ticker fills resting order
        paper_opt.seed_ticker(
            TickerSnapshot(
                route="TRADIER___OPT",
                symbol="AAPL261218C00200000",
                last_price=Decimal("30.80"),
                bid_price=Decimal("30.70"),
                ask_price=Decimal("30.80"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert paper_opt.fetch_open_orders("VA00001234") == ()
        pos = paper_opt.fetch_positions("VA00001234")
        assert len(pos) == 1
        assert pos[0].quantity == Decimal("2")
        assert pos[0].avg_entry_price == Decimal("30.80")


def test_l2_bt_api_discovery_and_execution_integration() -> None:
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    manifest = build_manifest()
    catalog = PluginCatalog([manifest])
    assert catalog.get_manifest("TRADIER") == manifest
    assert set(catalog.list_routes()) == {"TRADIER___STK", "TRADIER___OPT"}

    stk_feed = build_mock_feed(market_type="STK", environment="sandbox")
    opt_feed = build_mock_feed(market_type="OPT", environment="sandbox")
    rc_stk = RouteConfig(
        route="TRADIER___STK",
        account_id="VA00001234",
        environment="testnet",
        driver_mode="live",
        write_enabled=True,
    )
    rc_opt = RouteConfig(
        route="TRADIER___OPT",
        account_id="VA00001234",
        environment="testnet",
        driver_mode="live",
        write_enabled=True,
    )
    cfg = BtApiConfig(write_enabled=True, routes=(rc_stk, rc_opt))
    drv_stk = TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___STK"],
        route_config=rc_stk,
        feed=stk_feed,
    )
    drv_opt = TradierLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["TRADIER___OPT"],
        route_config=rc_opt,
        feed=opt_feed,
    )

    with bt_api_py.BtApi(
        cfg,
        catalog=catalog,
        drivers={"TRADIER___STK": drv_stk, "TRADIER___OPT": drv_opt},
    ) as api:
        caps = api.capabilities("TRADIER___STK")
        assert caps.supports("place_order") is True
        assert caps.supports("amend_order") is True
        assert caps.supports("kline_history") is True
        assert caps.supports("market_stream") is True
        assert caps.supports("cancel_all") is False

        tk = api.get_ticker("TRADIER___STK", "AAPL")
        assert tk.last_price == Decimal("225.45")

        opt_tk = api.get_ticker("TRADIER___OPT", "AAPL-2026-12-18-200-C")
        assert opt_tk.symbol == "AAPL261218C00200000"
        assert opt_tk.last_price == Decimal("31.85")

        bals = api.list_balances("TRADIER___STK").unwrap_verified()
        assert bals[0].available == Decimal("176001.00")

        placed = api.place_order(
            "TRADIER___STK",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("224.50"),
                client_order_id="L2-TRD-ORD-1",
            ),
        )
        assert placed.status == WriteStatus.SENT
        assert placed.order is not None
        assert placed.order.status == OrderLifecycleStatus.SUBMITTED

        amended = api.amend_order(
            "TRADIER___STK",
            AmendOrderRequest(
                symbol="AAPL",
                order_id=placed.order.order_id,
                new_price=Decimal("224.80"),
            ),
        )
        assert amended.status == WriteStatus.SENT
        assert amended.order is not None
        assert amended.order.price == Decimal("224.80")

        canceled = api.cancel_order(
            "TRADIER___STK",
            CancelOrderRequest(
                symbol="AAPL",
                order_id=placed.order.order_id,
            ),
        )
        assert canceled.status == WriteStatus.SENT
        assert canceled.order is not None
        assert canceled.order.status == OrderLifecycleStatus.CANCELED
