"""L1 Venue Contract Suite for `bt_api_tradier` (`BaseVenueContractSuite` + golden containers)."""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path

import pytest
from bt_api_base.adapter.plugins import resolve_lazy_ref
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.error import UnifiedErrorCode
from bt_api_base.testing.contract_suite import BaseVenueContractSuite

from bt_api_tradier.containers import (
    TradierAccountData,
    TradierBalanceData,
    TradierBarData,
    TradierOptionContractData,
    TradierOrderBookData,
    TradierOrderData,
    TradierPositionData,
    TradierSymbolData,
    TradierTickerData,
    TradierTradeData,
)
from bt_api_tradier.errors import TradierErrorTranslator, classify_tradier_error
from bt_api_tradier.manifest import build_manifest
from tests.conftest import load_golden, load_golden_text

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestTradierVenueContract(BaseVenueContractSuite):
    manifest_factory = staticmethod(build_manifest)
    expected_venue = "TRADIER"

    def test_pyproject_single_entrypoint_src_layout_and_python_311(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        assert project["requires-python"] == ">=3.11"
        assert any("bt_api_base>=1.0.0,<2.0.0" in dep for dep in project["dependencies"])

        entry_points = project["entry-points"]
        assert list(entry_points.keys()) == ["bt_api.providers"]
        assert "bt_api.plugins" not in entry_points
        assert entry_points["bt_api.providers"] == {
            "tradier": "bt_api_tradier.manifest:build_manifest"
        }

        # Verify legacy top-level fake package is completely removed
        assert not (REPO_ROOT / "bt_api_tradier").exists()
        assert (REPO_ROOT / "src" / "bt_api_tradier" / "manifest.py").is_file()

    def test_zero_bt_api_py_reverse_imports_in_src(self) -> None:
        src_root = REPO_ROOT / "src" / "bt_api_tradier"
        for py_file in src_root.rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("bt_api_py"), (
                            f"Reverse import in {py_file}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("bt_api_py"), f"Reverse import in {py_file}"

    def test_honest_capability_matrix_and_manifest_routes(self) -> None:
        manifest = self.build_manifest()
        assert manifest.credential_slots == (
            "access_token",
            "account_id",
            "refresh_token",
            "client_id",
            "client_secret",
        )
        assert set(manifest.routes.keys()) == {"TRADIER___STK", "TRADIER___OPT"}

        expected_caps = frozenset(
            {
                "market_stream",
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        )
        for route_key, route in manifest.routes.items():
            assert route.route_driver_ref is not None
            assert resolve_lazy_ref(route.route_driver_ref) is not None
            assert route.market_stream_ref is not None
            assert resolve_lazy_ref(route.market_stream_ref) is not None
            assert route.amend_semantics == "amend_atomic"
            assert route.capabilities == expected_caps, f"Mismatch on {route_key}"
            # Tradier provides NO bulk cancel_all REST endpoint
            assert "cancel_all" not in route.capabilities
            assert len(route.typed_ports) == 7

    def test_error_translator_and_cross_env_fault_classification(self) -> None:
        errors = load_golden("errors.json")

        mismatch = TradierErrorTranslator.translate(errors["apigee_product_mismatch"], "TRADIER")
        assert mismatch is not None
        assert mismatch.code == UnifiedErrorCode.PERMISSION_DENIED

        tok_err = TradierErrorTranslator.translate(errors["invalid_access_token"], "TRADIER")
        assert tok_err is not None
        assert tok_err.code == UnifiedErrorCode.INVALID_API_KEY

        exp_err = TradierErrorTranslator.translate(errors["expired_access_token"], "TRADIER")
        assert exp_err is not None
        assert exp_err.code == UnifiedErrorCode.SESSION_EXPIRED

        quota_err = TradierErrorTranslator.translate(errors["quota_violation"], "TRADIER")
        assert quota_err is not None
        assert quota_err.code == UnifiedErrorCode.RATE_LIMIT_EXCEEDED

        margin_err = TradierErrorTranslator.translate(errors["backoffice_margin_reject"], "TRADIER")
        assert margin_err is not None
        assert margin_err.code == UnifiedErrorCode.INSUFFICIENT_BALANCE

        param_err = TradierErrorTranslator.translate(errors["invalid_parameter"], "TRADIER")
        assert param_err is not None
        assert param_err.code == UnifiedErrorCode.INVALID_PARAMETER

        ok_res = TradierErrorTranslator.translate(
            load_golden("order_actions.json")["place_ack"], "TRADIER"
        )
        assert ok_res is None

        c_amb = classify_tradier_error(errors["gateway_timeout_ambiguous"], status_code=504)
        assert c_amb is not None
        assert c_amb.execution_unknown is True
        assert c_amb.definite_reject is False

    def test_all_10_frozen_containers_against_official_golden_samples(self) -> None:
        # 1. Equity Ticker (`bidsize=12` * 100 = 1200 shares) & Option Ticker (`bidsize=25`)
        eq_ticker = TradierTickerData(load_golden_text("quotes.json"), "AAPL", "STK", False)
        tk_data = self.assert_container_contract(eq_ticker)
        assert tk_data["last_price"] == pytest.approx(225.45)
        assert tk_data["bid_price"] == pytest.approx(225.40)
        assert tk_data["ask_price"] == pytest.approx(225.50)
        assert tk_data["bid_volume"] == pytest.approx(1200.0)
        assert tk_data["ask_volume"] == pytest.approx(800.0)

        opt_ticker = TradierTickerData(
            load_golden_text("quotes.json"), "AAPL261218C00200000", "OPT", False
        )
        opt_tk_data = self.assert_container_contract(opt_ticker)
        assert opt_tk_data["last_price"] == pytest.approx(31.85)
        assert opt_tk_data["bid_volume"] == pytest.approx(25.0)
        assert opt_tk_data["ask_volume"] == pytest.approx(30.0)

        # 2. Level-1 NBBO OrderBook (`book_depth_level == 1`)
        book = TradierOrderBookData(load_golden_text("quotes.json"), "AAPL", "STK", False)
        ob_data = self.assert_container_contract(book)
        assert ob_data["book_depth_level"] == 1
        assert ob_data["bid_price_list"] == [pytest.approx(225.40)]
        assert ob_data["ask_price_list"] == [pytest.approx(225.50)]

        # 3. Historical Daily & 1-Minute Timesales Bars
        bars_bundle = load_golden("bars_history_timesales.json")
        day_bar = TradierBarData(bars_bundle["history_daily"], "AAPL", "STK", True)
        day_data = self.assert_container_contract(day_bar)
        assert day_data["open_price"] == pytest.approx(221.50)
        assert day_data["close_price"] == pytest.approx(223.60)

        min_bar = TradierBarData(bars_bundle["timesales_1min"], "AAPL", "STK", True)
        min_data = self.assert_container_contract(min_bar)
        assert min_data["open_price"] == pytest.approx(224.10)
        assert min_data["close_price"] == pytest.approx(224.50)
        assert min_data["vwap"] == pytest.approx(224.34)

        # 4. Option Chain Contract with ORATS Greeks (`TradierOptionContractData`)
        chain = load_golden("option_chains.json")["options"]["option"][0]
        opt_contract = TradierOptionContractData(chain, "AAPL261218C00200000", "OPT", True)
        oc_data = self.assert_container_contract(opt_contract)
        assert oc_data["underlying"] == "AAPL"
        assert oc_data["strike"] == pytest.approx(200.0)
        assert oc_data["option_type"] == "call"
        assert oc_data["delta"] == pytest.approx(0.8142)
        assert oc_data["gamma"] == pytest.approx(0.0118)
        assert oc_data["mid_iv"] == pytest.approx(0.2810)
        assert oc_data["open_interest"] == 14820

        # 5. Order (`place_ack` -> SUBMITTED, NEVER fake FILLED!) & Multileg Order
        actions = load_golden("order_actions.json")
        place_ord = TradierOrderData(actions["place_ack"], "AAPL", "STK", True)
        po_data = self.assert_container_contract(place_ord)
        assert po_data["order_id"] == "9100099"
        assert po_data["order_status"] == OrderStatus.SUBMITTED.value

        mleg_ord = TradierOrderData(actions["multileg_order"], "AAPL", "OPT", True)
        ml_data = self.assert_container_contract(mleg_ord)
        assert ml_data["order_class"] == "multileg"
        assert ml_data["leg_count"] == 2
        assert ml_data["order_status"] == OrderStatus.ACCEPTED.value

        # 6. Positions (Equity 100 sh @ $21,850 -> $218.50; Option -5 ct @ -$2,450 -> $4.90!)
        eq_pos = TradierPositionData(
            load_golden_text("positions.json"), "AAPL", "STK", False, target_symbol="AAPL"
        )
        ep_data = self.assert_container_contract(eq_pos)
        assert ep_data["position_side"] == "LONG"
        assert ep_data["position_volume"] == pytest.approx(100.0)
        assert ep_data["avg_price"] == pytest.approx(218.50)

        opt_pos = TradierPositionData(
            load_golden_text("positions.json"),
            "AAPL261218C00200000",
            "OPT",
            False,
            target_symbol="AAPL261218C00200000",
        )
        op_data = self.assert_container_contract(opt_pos)
        assert op_data["position_side"] == "SHORT"
        assert op_data["position_volume"] == pytest.approx(5.0)
        assert op_data["avg_price"] == pytest.approx(4.90)

        # 7. Trades (Market WS `trade` frame & `/history` trade event)
        ws_trade_frame = load_golden("stream_sessions_ws.json")["market_ws_frames"]["trade_aapl"]
        trd = TradierTradeData(ws_trade_frame, "AAPL", "STK", True)
        tr_data = self.assert_container_contract(trd)
        assert tr_data["trade_price"] == pytest.approx(225.45)
        assert tr_data["trade_volume"] == pytest.approx(100.0)

        # 8. Balances & Account (Margin, PDT, Cash)
        bal = TradierBalanceData(
            load_golden_text("balances_margin.json"),
            "USD",
            "STK",
            False,
            account_id="VA00001234",
        )
        bal_data = self.assert_container_contract(bal)
        assert bal_data["account_type"] == "margin"
        assert bal_data["stock_buying_power"] == pytest.approx(176001.00)
        assert bal_data["option_buying_power"] == pytest.approx(88000.50)

        pdt_cash = load_golden("balances_pdt_cash.json")
        pdt_acct = TradierAccountData(pdt_cash["pdt_account"], "USD", "STK", True)
        pdt_data = self.assert_container_contract(pdt_acct)
        assert pdt_data["account_type"] == "pdt"
        assert pdt_data["day_trade_buying_power"] == pytest.approx(140800.00)

        cash_bal = TradierBalanceData(pdt_cash["cash_account"], "USD", "STK", True)
        cash_data = self.assert_container_contract(cash_bal)
        assert cash_data["account_type"] == "cash"
        assert cash_data["available_margin"] == pytest.approx(10000.00)

        # 9. Symbol specification (`TradierSymbolData`)
        sec_row = load_golden("market_reference.json")["lookup_securities"]["securities"][
            "security"
        ][0]
        sym = TradierSymbolData(sec_row, True)
        sym_data = self.assert_container_contract(sym)
        assert sym_data["symbol_name"] == "AAPL"
        assert sym_data["quote_asset"] == "USD"
        assert sym_data["price_tick"] == pytest.approx(0.01)
