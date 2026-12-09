# bt_api_tradier

Official **Tradier Brokerage API v1** (`https://docs.tradier.com/`) L1 provider plugin for the `bt_api` family (`bt_api_base>=1.0.0,<2.0.0`, Python `>=3.11`, `src/` layout).

## Highlights

- **Single `bt_api.providers` Entry Point**: `tradier = "bt_api_tradier.manifest:build_manifest"` exporting `TRADIER___STK` (US Equities & ETFs) and `TRADIER___OPT` (US Listed Options, OCC symbols, ORATS Greeks).
- **Strict Sandbox vs. Production Separation**:
  - Production (`environment="live"`): `https://api.tradier.com/v1` (`120 req/min`), HTTP Streaming `https://stream.tradier.com/v1`, WebSocket Market & Account Streaming `wss://ws.tradier.com/v1/{markets,accounts}/events`.
  - Sandbox (`environment="sandbox"`): `https://sandbox.tradier.com/v1` (`60 req/min`, 15-minute delayed data, separate sandbox Bearer token & paper `account_id`; streaming fails closed per official Tradier FAQ).
  - Local Paper (`environment="paper"`): Isolated deterministic USD ledger (`simulated=True`) for offline tests and dry-runs.
- **Real REST & WebSocket Coverage (38+ Endpoints)**:
  - OAuth 2.0 Bearer authentication (`Authorization: Bearer <token>`, `Accept: application/json`) & Partner OAuth token exchange/refresh.
  - User Profile, Account Balances (`margin`, `cash`, `pdt`), Historical Balances, Positions, Position Groups CRUD, Account History, Closed Gain/Loss, Orders & Single Order (`includeTags=true`).
  - Equity, Option, Multileg, Combo, OTO, OCO, OTOCO, Order Preview (`preview=true`), Atomic Change Order (`PUT`, price/stop/type/duration in-place; rejects quantity modification per official spec), and Cancel Order (`DELETE`).
  - Level-1 NBBO Quotes (`GET`/`POST`), Option Chains with ORATS Greeks, Option Expirations, Option Strikes, Option Symbol Lookup, Historical OHLCV (`daily`/`weekly`/`monthly`), Intraday Time & Sales (`tick`/`1min`/`5min`/`15min`), Easy-to-Borrow (`etb`), Market Clock, Market Calendar, Search & Lookup, Watchlists CRUD, and Streaming Session Creation.
- **L0 Write Safety & Frozen Decimal Containers**: Single-use `WriteAdmissionGrant` consumption, `OrderLifecycleStatus.SUBMITTED` non-auto-fill order placement, single-attempt wire guard (`AmbiguousWriteError` -> `EXECUTION_UNKNOWN`), and `freeze()`-immutable containers.
