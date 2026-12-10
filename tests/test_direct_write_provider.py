"""Tests for `TradierDirectWriteProvider` single-attempt write safety on `STK` and `OPT`."""

from __future__ import annotations

import queue
from decimal import Decimal
from urllib.parse import parse_qs

import httpx
import pytest
from bt_api_base.contracts.errors import WriteAdmissionDeniedError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    PositionEffect,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_tradier.direct_write_provider import TradierDirectWriteProvider
from bt_api_tradier.feeds.stock import TradierRequestDataStock
from tests.conftest import build_mock_feed, load_golden


def _grant(
    writer: TradierDirectWriteProvider,
    *,
    intent_id: str,
    account_id: str = "VA00001234",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = writer.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route=writer.route,
        session_generation=writer.current_session_generation(),
        native_identity=native,
    )


def test_stk_and_opt_place_amend_cancel_and_change_order_quantity_guard() -> None:
    stk_reqs: list[httpx.Request] = []
    stk_feed = build_mock_feed(market_type="STK", recorded_requests=stk_reqs)
    stk_writer = TradierDirectWriteProvider(stk_feed, route="TRADIER___STK")
    try:
        # 1. Single-use grant consumption & equity `place_order` -> SUBMITTED (never FILLED!)
        g1 = _grant(stk_writer, intent_id="int-stk-1", client_order_id="TRD-PLACE-0099")
        out1 = stk_writer.send_single_write(
            g1,
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("224.50"),
                client_order_id="TRD-PLACE-0099",
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        assert out1.order.order_id == "9100099"
        assert out1.order.status == OrderLifecycleStatus.SUBMITTED
        assert out1.order.filled_quantity == Decimal("0")

        # Reusing a consumed grant MUST fail closed with WriteAdmissionDeniedError
        with pytest.raises(WriteAdmissionDeniedError):
            stk_writer.send_single_write(
                g1,
                "cancel_order",
                CancelOrderRequest(symbol="AAPL", order_id="9100099"),
            )

        # 2. Unsupported `IOC` time-in-force rejected deterministically
        out_ioc = stk_writer.send_single_write(
            _grant(stk_writer, intent_id="int-stk-ioc"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("224.50"),
                time_in_force=TimeInForce.IOC,
            ),
        )
        assert out_ioc.status == WriteStatus.DEFINITE_REJECT
        assert out_ioc.error_code == "INVALID_ORDER_PARAMETER"

        # 3. Official Change Order (`PUT /orders/{id}`): `new_quantity` change MUST reject!
        out_qty_rej = stk_writer.send_single_write(
            _grant(stk_writer, intent_id="int-stk-amend-qty"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL",
                order_id="9100099",
                new_price=Decimal("225.00"),
                new_quantity=Decimal("20"),
                quantity_unit="shares",
            ),
        )
        assert out_qty_rej.status == WriteStatus.DEFINITE_REJECT
        assert out_qty_rej.error_code == "AMEND_QUANTITY_UNSUPPORTED"

        # Price-only Change Order succeeds atomically in-place preserving `order_id`
        out_amend = stk_writer.send_single_write(
            _grant(stk_writer, intent_id="int-stk-amend-px"),
            "amend_order",
            AmendOrderRequest(
                symbol="AAPL",
                client_order_id="TRD-PLACE-0099",
                new_price=Decimal("225.10"),
            ),
        )
        assert out_amend.status == WriteStatus.SENT
        assert out_amend.order is not None
        assert out_amend.order.order_id == "9100099"
        assert out_amend.order.price == Decimal("225.10")

        # 4. Cancel Order (`DELETE /orders/{id}`) -> CANCELED
        out_cancel = stk_writer.send_single_write(
            _grant(stk_writer, intent_id="int-stk-cancel"),
            "cancel_order",
            CancelOrderRequest(symbol="AAPL", client_order_id="TRD-PLACE-0099"),
        )
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED
    finally:
        stk_feed.disconnect()

    # 5. Option route (`TRADIER___OPT`): `class=option`, `option_symbol`, `sell_to_close`
    opt_reqs: list[httpx.Request] = []
    opt_feed = build_mock_feed(market_type="OPT", recorded_requests=opt_reqs)
    opt_writer = TradierDirectWriteProvider(opt_feed, route="TRADIER___OPT")
    try:
        out_opt = opt_writer.send_single_write(
            _grant(opt_writer, intent_id="int-opt-1", client_order_id="TRD-OPT-CLOSE-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL261218C00200000",
                side=OrderSide.SELL,
                order_type=OrderType.LIMIT,
                quantity=Decimal("2"),
                quantity_unit="contracts",
                price=Decimal("32.10"),
                position_effect=PositionEffect.CLOSE,
                client_order_id="TRD-OPT-CLOSE-1",
            ),
        )
        assert out_opt.status == WriteStatus.SENT
        assert out_opt.order is not None
        assert out_opt.order.symbol == "AAPL261218C00200000"
        assert out_opt.order.quantity_unit == "contracts"
        assert out_opt.order.status == OrderLifecycleStatus.SUBMITTED

        # Verify wire form payload sent `class=option`, `option_symbol=AAPL261218C00200000`,
        # `symbol=AAPL`, and `side=sell_to_close`!
        form = parse_qs(opt_reqs[-1].content.decode("utf-8"))
        assert form["class"] == ["option"]
        assert form["symbol"] == ["AAPL"]
        assert form["option_symbol"] == ["AAPL261218C00200000"]
        assert form["side"] == ["sell_to_close"]
        assert form["quantity"] == ["2"]
    finally:
        opt_feed.disconnect()


def test_post_wire_timeout_and_5xx_return_execution_unknown_with_single_wire_attempt() -> None:
    attempts = 0
    secret_tok = "trd-sensitive-bearer-tok-777"

    def _timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ReadTimeout(
            f"timeout after Authorization: Bearer {secret_tok}", request=request
        )

    q: queue.Queue[object] = queue.Queue()
    feed = TradierRequestDataStock(
        q,
        environment="sandbox",
        account_id="VA00001234",
        access_token=secret_tok,
        max_read_retries=3,
        transport=httpx.MockTransport(_timeout_handler),
    )
    writer = TradierDirectWriteProvider(feed, route="TRADIER___STK")
    try:
        out = writer.send_single_write(
            _grant(writer, intent_id="int-timeout-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("220.00"),
            ),
        )
        assert attempts == 1
        assert out.status == WriteStatus.EXECUTION_UNKNOWN
        assert out.execution_unknown is True
        assert secret_tok not in (out.error_message or "")
    finally:
        feed.disconnect()

    # Backoffice margin rejection (`400`) -> DEFINITE_REJECT (`INSUFFICIENT_BUYING_POWER`)
    margin_err = load_golden("errors.json")["backoffice_margin_reject"]
    rej_feed = TradierRequestDataStock(
        q,
        environment="sandbox",
        account_id="VA00001234",
        access_token=secret_tok,
        transport=httpx.MockTransport(lambda _req: httpx.Response(400, json=margin_err)),
    )
    rej_writer = TradierDirectWriteProvider(rej_feed, route="TRADIER___STK")
    try:
        rej_out = rej_writer.send_single_write(
            _grant(rej_writer, intent_id="int-margin-1"),
            "place_order",
            OrderRequest(
                symbol="AAPL",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10000"),
                quantity_unit="shares",
                price=Decimal("225.00"),
            ),
        )
        assert rej_out.status == WriteStatus.DEFINITE_REJECT
        assert rej_out.error_code == "INSUFFICIENT_BUYING_POWER"
    finally:
        rej_feed.disconnect()
