# bt_api_tradier

Official **Tradier Brokerage API v1** (`https://docs.tradier.com/`) L1 provider plugin for the `bt_api` ecosystem (`bt_api_base>=1.0.0,<2.0.0`, Python `>=3.11`, `src/` layout).

## Highlights

- **Single `bt_api.providers` Entry Point**: `tradier = "bt_api_tradier.manifest:build_manifest"` exporting `TRADIER___STK` (US Equities & ETFs) and `TRADIER___OPT` (US Listed Options, 21-char/compact OCC symbols, ORATS Greeks).
- **PEP 562 Lazy Top-Level Exports**: `import bt_api_tradier` resolves all 47 public symbols in `bt_api_tradier.__all__` lazily on demand while preserving full static `mypy` type checking (`py.typed`).
- **Sync & Async REST + WebSocket Coverage (38+ Endpoints)**:
  - OAuth 2.0 Bearer authentication (`Authorization: Bearer <token>`, `Accept: application/json`) & Partner OAuth token exchange/refresh.
  - User Profile, Account Balances (`margin`, `cash`, `pdt`), Historical Balances, Positions, Position Groups CRUD, Account History, Closed Gain/Loss, Orders & Single Order (`includeTags=true`).
  - Equity, Option, Multileg, Combo, OTO, OCO, OTOCO, Order Preview (`preview=true`), Atomic Change Order (`PUT`, price/stop/type/duration in-place; rejects quantity modification per official spec), and Cancel Order (`DELETE`).
  - Level-1 NBBO Quotes (`GET`/`POST`), Option Chains with ORATS Greeks, Option Expirations, Option Strikes, Option Symbol Lookup, Historical OHLCV (`daily`/`weekly`/`monthly`), Intraday Time & Sales (`tick`/`1min`/`5min`/`15min`), Easy-to-Borrow (`etb`), Market Clock, Market Calendar, Search & Lookup, Watchlists CRUD, and Streaming Session Creation.
  - Symmetrical `async_*` high-level REST methods on `TradierRequestData` backed by `AsyncHttpEngine`.
- **L0 Write Safety & Frozen Decimal Containers**: Single-use `WriteAdmissionGrant` consumption, terminal-order amend/cancel guards, active `client_order_id` deduplication, `OrderLifecycleStatus.SUBMITTED` non-auto-fill placement, single-attempt wire guard (`AmbiguousWriteError` -> `EXECUTION_UNKNOWN`), and `freeze()`-immutable containers.

## Environment & Rate-Limit Separation Matrix

`sandbox` and `live` never share domains, credentials, account numbers, or rate-limit buckets:

| Environment | REST Base URL | Rate Limit & Data Delay | WebSocket / HTTP Streaming | Execution Mode |
| :--- | :--- | :--- | :--- | :--- |
| `live` | `https://api.tradier.com/v1` | `120 req/min` (real-time market data; `60 req/min` on `/accounts/*`) | `wss://ws.tradier.com/v1/{markets,accounts}/events` & `https://stream.tradier.com/v1` | Live production brokerage execution (`simulated=False`) |
| `sandbox` | `https://sandbox.tradier.com/v1` | `60 req/min` across endpoints (15-minute delayed market data; separate sandbox Bearer token & `VA*` paper `account_id`) | Disabled per official Tradier FAQ (fails closed with `CapabilityNotSupportedError`) | Remote Tradier Paper Trading (`simulated=True`) |
| `paper` | None (offline local ledger) | Unlimited local deterministic simulation | Offline deterministic stream testing | Isolated local USD ledger (`simulated=True`) |

## Installation

```bash
pip install -e ".[dev]"
```

## Quickstart

### 1. Manifest Discovery & Routes

```python
from bt_api_tradier import build_manifest

manifest = build_manifest()
assert manifest.venue == "TRADIER"
assert sorted(manifest.routes) == ["TRADIER___OPT", "TRADIER___STK"]
```

### 2. Route Driver & Single-Write Safety (`paper` / `sandbox` / `live`)

```python
from dataclasses import dataclass, field
from decimal import Decimal

from bt_api_base.contracts.models import OrderRequest, OrderSide, OrderType
from bt_api_base.contracts.write_safety import WriteAdmissionGrant
from bt_api_tradier import TradierLiveRouteDriver, build_manifest


@dataclass
class RouteConfig:
    account_id: str = "VA00001234"
    environment: str = "paper"  # "paper" | "sandbox" | "live"
    write_enabled: bool = True
    options: dict[str, str] = field(
        default_factory=lambda: {"initial_equity_usd": "100000"}
    )


manifest = build_manifest()
with TradierLiveRouteDriver(
    manifest=manifest,
    descriptor=manifest.routes["TRADIER___STK"],
    route_config=RouteConfig(),
) as driver:
    native_id = driver.reserve_native_identity(account_id="VA00001234")
    grant = WriteAdmissionGrant(
        intent_id="demo-buy-aapl-01",
        route="TRADIER___STK",
        session_generation=driver.current_session_generation(),
        native_identity=native_id,
    )
    outcome = driver.send_single_write(
        grant,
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
    print(outcome.status, outcome.order)
```

### 3. Sync & Async REST Feeds and OCC Option Chains (ORATS Greeks)

```python
import queue

from bt_api_tradier import (
    TradierRequestDataOption,
    TradierRequestDataStock,
    format_occ_option_symbol,
)

occ_symbol = format_occ_option_symbol("AAPL", "2026-12-18", "C", "200")
assert occ_symbol == "AAPL261218C00200000"


def fetch_sandbox_quotes() -> None:
    feed = TradierRequestDataStock(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="<YOUR_SANDBOX_BEARER_TOKEN>",
    )
    try:
        tickers = feed.get_quotes(["AAPL", "BRK.B"]).get_data()
        for ticker in tickers:
            print(ticker.get_symbol_name(), ticker.get_last_price())
    finally:
        feed.disconnect()


async def fetch_option_chain_async() -> None:
    async with TradierRequestDataOption(
        queue.Queue(),
        environment="sandbox",
        account_id="VA00001234",
        access_token="<YOUR_SANDBOX_BEARER_TOKEN>",
    ) as opt_feed:
        contracts = (
            await opt_feed.async_get_option_chains("AAPL", "2026-12-18", greeks=True)
        ).get_data()
        for contract in contracts:
            print(contract.symbol_name, contract.delta, contract.mid_iv)
```

### 4. Production WebSocket Market & Account Streaming

```python
from bt_api_tradier import TradierAccountStream, TradierMarketStream


def run_live_streams(market_session_id: str, account_session_id: str) -> None:
    with TradierMarketStream(
        route="TRADIER___STK",
        environment="live",
        session_id=market_session_id,
        filters=("quote", "trade", "timesale"),
    ) as market_ws:
        market_ws.start()
        market_ws.subscribe(["AAPL", "SPY"])
        market_ws.unsubscribe(["SPY"])

    with TradierAccountStream(
        route="TRADIER___STK",
        account_id="00000001",
        environment="live",
        session_id=account_session_id,
    ) as account_ws:
        account_ws.start()
```

## Quality Gates & Offline Verification

```bash
ruff check --no-cache src tests
mypy --config-file pyproject.toml src/bt_api_tradier tests
pytest -W error::ResourceWarning tests -q
```
