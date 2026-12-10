# bt_api_5paisa

Indian **5paisa Xstream** stock, equity/index F&O, currency, and commodity derivatives L1 provider for `bt_api` (`bt_api_base >= 1.0.0, < 2.0.0`, Python `>= 3.11`).

## Architecture & Key Invariants

- **Single `bt_api.providers` Entry Point**: `5paisa = "bt_api_5paisa.manifest:build_manifest"` (`venue="5PAISA"`, route `"5PAISA___STK"`), zero `bt_api_py` runtime dependency inside `src/bt_api_5paisa/`.
- **Strict Environment Separation (`endpoints.py`)**:
  - `environment="live"` (`execution_backend="venue_live"`): connects strictly over TLS to `https://openapi.5paisa.com` (WCF `/VendorsAPI/Service1.svc/...` & `/V2/historical/...`), OAuth portal `https://dev-openapi.5paisa.com/WebVendorLogin/VLogin/Index`, and streaming WebSocket `openfeed.5paisa.com` (with JWT `RedirectServer` `A`/`B`/`C` routing). Live production writes require `options["allow_production_write"] = "true"`.
  - `environment="paper"`: 5paisa Xstream provides **no** public broker-hosted UAT/sandbox REST server. Requesting `sandbox`/`testnet`/`uat` fails closed (`ContractError`); `paper` is strictly isolated to `https://mock.5paisa.local` (`venue_mock`) or the deterministic in-memory INR ledger (`local_paper`, explicitly tagged `simulated=True`).
- **Indian Broker OMS Semantics (`direct_write_provider.py`)**:
  - Single-attempt `WriteAdmissionGrant.consume()` before wire I/O (`wire_attempts == 1`).
  - `V1/PlaceOrderRequest` returns `BrokerOrderID`, `RemoteOrderID`, and `"ExchOrderID": "0"` prior to exchange confirmation; new orders are projected as `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`), never fake `FILLED`.
  - `V1/ModifyOrderRequest` and `V1/CancelOrderRequest` require a confirmed non-zero `ExchOrderID`, automatically resolved via idempotent `V3/OrderStatus` / `V4/OrderBook` reads when addressed by `BrokerOrderID` or `client_order_id`.
  - Ambiguous WCF `head.status == "-1"`, XHTML `"Request Error"`, and post-wire timeouts / HTTP 5xx map to `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) with zero retries.
- **Honest Capability Matrix (`manifest.py`)**:
  - Declared: `market_stream`, `kline_history`, `account_snapshot`, `positions_snapshot`, `orders_snapshot`, `place_order`, `cancel_order`, `amend_order`.
  - Excluded: `cancel_all` (no bulk cancel endpoint), paid `Ultra-Trader-Pack` (`20-MarketDepth`, `Ideas`), interactive browser `EDIS`, and unpublished `Options greeks`.
