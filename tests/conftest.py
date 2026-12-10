"""Shared golden-fixture loaders and mock HTTP transport builders for `bt_api_tradier` tests."""

from __future__ import annotations

import json
import os
import queue
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest

from bt_api_tradier.feeds.option import TradierRequestDataOption
from bt_api_tradier.feeds.request_base import TradierRequestData
from bt_api_tradier.feeds.stock import TradierRequestDataStock

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


@pytest.fixture(autouse=True)
def _isolate_tradier_host_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent developer host `TRADIER_*` environment variables from leaking into tests."""
    for key in list(os.environ):
        if key.startswith("TRADIER_"):
            monkeypatch.delenv(key, raising=False)


def load_golden_text(filename: str) -> str:
    return (GOLDEN_DIR / filename).read_text(encoding="utf-8")


def load_golden(filename: str) -> Any:
    return json.loads(load_golden_text(filename))


def build_tradier_mock_transport(
    *,
    recorded_requests: list[httpx.Request] | None = None,
    empty_positions_orders: bool = False,
) -> httpx.MockTransport:
    """Build an `httpx.MockTransport` serving official Tradier Brokerage API v1 golden payloads."""
    profile_data = load_golden("user_profile.json")
    balances_data = load_golden("balances_margin.json")
    positions_data = (
        load_golden("positions_quirks.json")["empty_null"]
        if empty_positions_orders
        else load_golden("positions.json")
    )
    orders_data = {"orders": "null"} if empty_positions_orders else load_golden("orders.json")
    order_actions = load_golden("order_actions.json")
    history_bundle = load_golden("account_history.json")
    quotes_data = load_golden("quotes.json")
    chains_data = load_golden("option_chains.json")
    opt_meta = load_golden("options_meta.json")
    bars_bundle = load_golden("bars_history_timesales.json")
    mkt_ref = load_golden("market_reference.json")
    stream_bundle = load_golden("stream_sessions_ws.json")
    wl_bundle = load_golden("watchlists_groups.json")

    def _handler(request: httpx.Request) -> httpx.Response:
        if recorded_requests is not None:
            recorded_requests.append(request)

        path = request.url.path
        method = request.method.upper()
        headers = {
            "Content-Type": "application/json",
            "X-Ratelimit-Allowed": "120" if "api.tradier.com" in str(request.url) else "60",
            "X-Ratelimit-Used": "1",
            "X-Ratelimit-Available": "119" if "api.tradier.com" in str(request.url) else "59",
            "X-Ratelimit-Expiry": "1765292460000",
        }

        # OAuth endpoints use Basic auth; all other /v1 endpoints require Bearer token
        if path.endswith(("/oauth/accesstoken", "/oauth/refreshtoken")):
            auth_hdr = request.headers.get("Authorization", "")
            if not auth_hdr.startswith("Basic "):
                return httpx.Response(
                    401,
                    json=load_golden("errors.json")["invalid_access_token"],
                    headers=headers,
                )
            return httpx.Response(200, json=wl_bundle["oauth_token"], headers=headers)

        auth_hdr = request.headers.get("Authorization", "")
        if not auth_hdr.startswith("Bearer "):
            return httpx.Response(
                401,
                json=load_golden("errors.json")["invalid_access_token"],
                headers=headers,
            )

        if path.endswith("/user/profile") and method == "GET":
            return httpx.Response(200, json=profile_data, headers=headers)

        if path.endswith("/balances") and method == "GET":
            return httpx.Response(200, json=balances_data, headers=headers)

        if path.endswith("/historical-balances") and method == "GET":
            return httpx.Response(
                200,
                json={"balances": {"balance": [{"date": "2026-12-08", "value": 128000.0}]}},
                headers=headers,
            )

        if path.endswith("/positions") and method == "GET":
            return httpx.Response(200, json=positions_data, headers=headers)

        if path.endswith("/history") and "markets" not in path and method == "GET":
            return httpx.Response(
                200, json={"history": history_bundle["history"]}, headers=headers
            )

        if path.endswith("/gainloss") and method == "GET":
            return httpx.Response(
                200, json={"gainloss": history_bundle["gainloss"]}, headers=headers
            )

        if "/position-groups" in path:
            if method == "DELETE":
                return httpx.Response(200, json={"status": "ok"}, headers=headers)
            return httpx.Response(200, json=wl_bundle["position_groups"], headers=headers)

        if "/accounts/" in path and "/orders" in path:
            if method == "GET":
                if path.endswith("/orders"):
                    return httpx.Response(200, json=orders_data, headers=headers)
                oid = path.rsplit("/", 1)[-1]
                raw_orders = orders_data.get("orders")
                order_list = (
                    raw_orders.get("order", []) if isinstance(raw_orders, dict) else []
                )
                for row in order_list:
                    if str(row.get("id")) == oid:
                        return httpx.Response(200, json={"order": row}, headers=headers)
                if oid == "9100099":
                    return httpx.Response(
                        200,
                        json={
                            "order": {
                                "id": 9100099,
                                "type": "limit",
                                "symbol": "AAPL",
                                "side": "buy",
                                "quantity": 10.0,
                                "status": "open",
                                "duration": "day",
                                "price": 224.50,
                                "exec_quantity": 0.0,
                                "class": "equity",
                                "tag": "TRD-PLACE-0099",
                            }
                        },
                        headers=headers,
                    )
                return httpx.Response(
                    404, json=load_golden("errors.json")["order_not_found"], headers=headers
                )
            if method == "POST":
                form_data = parse_qs(request.content.decode("utf-8"))
                if form_data.get("preview") == ["true"]:
                    return httpx.Response(200, json=order_actions["preview"], headers=headers)
                return httpx.Response(200, json=order_actions["place_ack"], headers=headers)
            if method == "PUT":
                return httpx.Response(200, json=order_actions["modify_ack"], headers=headers)
            if method == "DELETE":
                return httpx.Response(200, json=order_actions["cancel_ack"], headers=headers)

        if path.endswith("/markets/quotes"):
            raw_syms = (
                parse_qs(request.content.decode("utf-8")).get("symbols", [""])[0]
                if method == "POST"
                else request.url.params.get("symbols", "")
            )
            wanted = {s.strip().upper() for s in raw_syms.split(",") if s.strip()}
            all_q = quotes_data["quotes"]["quote"]
            matched = [q for q in all_q if str(q.get("symbol", "")).upper() in wanted] or all_q
            q_body = matched[0] if len(matched) == 1 else matched
            return httpx.Response(200, json={"quotes": {"quote": q_body}}, headers=headers)

        if path.endswith("/markets/options/chains"):
            return httpx.Response(200, json=chains_data, headers=headers)

        if path.endswith("/markets/options/expirations"):
            return httpx.Response(200, json=opt_meta["expirations"], headers=headers)

        if path.endswith("/markets/options/strikes"):
            return httpx.Response(200, json=opt_meta["strikes"], headers=headers)

        if path.endswith("/markets/options/lookup"):
            return httpx.Response(200, json=opt_meta["lookup"], headers=headers)

        if path.endswith("/markets/history"):
            return httpx.Response(200, json=bars_bundle["history_daily"], headers=headers)

        if path.endswith("/markets/timesales"):
            return httpx.Response(200, json=bars_bundle["timesales_1min"], headers=headers)

        if path.endswith("/markets/clock"):
            return httpx.Response(200, json=mkt_ref["clock"], headers=headers)

        if path.endswith("/markets/calendar"):
            return httpx.Response(200, json=mkt_ref["calendar"], headers=headers)

        if path.endswith(("/markets/lookup", "/markets/search", "/markets/etb")):
            return httpx.Response(200, json=mkt_ref["lookup_securities"], headers=headers)

        if path.endswith("/markets/events/session") and method == "POST":
            return httpx.Response(200, json=stream_bundle["market_session"], headers=headers)

        if path.endswith("/accounts/events/session") and method == "POST":
            return httpx.Response(200, json=stream_bundle["account_session"], headers=headers)

        if "/watchlists" in path:
            return httpx.Response(200, json=wl_bundle["watchlists"], headers=headers)

        return httpx.Response(404, json={"errors": {"error": f"unhandled {method} {path}"}})

    return httpx.MockTransport(_handler)


def build_mock_feed(
    *,
    market_type: str = "STK",
    environment: str = "sandbox",
    account_id: str = "VA00001234",
    access_token: str | None = None,
    recorded_requests: list[httpx.Request] | None = None,
    empty_positions_orders: bool = False,
) -> TradierRequestData:
    transport = build_tradier_mock_transport(
        recorded_requests=recorded_requests,
        empty_positions_orders=empty_positions_orders,
    )
    q: queue.Queue[Any] = queue.Queue()
    cls = TradierRequestDataOption if market_type.upper() == "OPT" else TradierRequestDataStock
    eff_tok = access_token if access_token is not None else "trd-demo-tok-12345"
    return cls(
        q,
        environment=environment,
        account_id=account_id,
        access_token=eff_tok,
        refresh_token="trd-demo-refresh-999",
        client_id="trd-client-id",
        client_secret="trd-client-secret",
        transport=transport,
    )
