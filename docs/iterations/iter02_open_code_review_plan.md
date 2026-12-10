# Iteration 02 — `bt_api_5paisa` Alibaba Open Code Review Delegate Plan

- **Repository**: `bt_api_5paisa` (`5PAISA___STK`, Indian 5paisa Xstream L1 Venue Provider)
- **Branch**: `dev` (baseline commit `05d6092`, `main` untouched at `f0a3309`)
- **Status**: **COMPLETED** (`PLAN-OCR-01` `6bb74e6`, `OCR-01`..`OCR-10` `9ee6d07`..`ce3515b`, `30 passed` L1+L2 / `29 passed, 1 skipped` pure L1+L0, `0` `ruff` / strict `mypy` errors across `34` Python files)
- **Review Engine**: Alibaba Open Code Review (`alibaba/open-code-review`) Delegation Mode (`ocr delegate preview --from main --format json` + `ocr delegate rule --format json` + 100% full-repository line-by-line inspection & live Python verification probes)
- **Deterministic Coverage Accounting**:
  - `total_files`: `55` (`28` under `src/` incl. `py.typed`, `20` under `tests/` incl. `13` golden fixtures, `7` root/CI/docs/LICENSE files)
  - `reviewed_files`: `55` (`54` baseline + `LICENSE` added in `OCR-10`)
  - `skipped_files`: `0`
  - `coverage_rate`: `100.0%`

---

## 1. File Inventory & Verification Methodology

### 1.1 Shard Inventory (100.0% Reviewed)
1. **Shard A — Package Surface, Endpoints, Auth & Errors (8 files)**:
   `src/bt_api_5paisa/__init__.py`, `src/bt_api_5paisa/py.typed`, `src/bt_api_5paisa/manifest.py`, `src/bt_api_5paisa/endpoints.py`, `src/bt_api_5paisa/exchange_data.py`, `src/bt_api_5paisa/auth.py`, `src/bt_api_5paisa/errors.py`, `src/bt_api_5paisa/symbol_codec.py`.
2. **Shard B — Transport, REST Feed, WebSocket & Typed Ports (6 files)**:
   `src/bt_api_5paisa/feeds/__init__.py`, `src/bt_api_5paisa/feeds/request_base.py`, `src/bt_api_5paisa/feeds/stock.py`, `src/bt_api_5paisa/websocket.py`, `src/bt_api_5paisa/typed_ports.py`, `src/bt_api_5paisa/normalization.py`.
3. **Shard C — OMS Write Safety, Route Driver, Paper Ledger & Instrument Rules (4 files)**:
   `src/bt_api_5paisa/direct_write_provider.py`, `src/bt_api_5paisa/live_route_driver.py`, `src/bt_api_5paisa/_paper_mixin.py`, `src/bt_api_5paisa/instrument_rules.py`.
4. **Shard D — Frozen Containers (10 files)**:
   `src/bt_api_5paisa/containers/__init__.py`, `src/bt_api_5paisa/containers/_helpers.py`, `src/bt_api_5paisa/containers/accounts.py`, `src/bt_api_5paisa/containers/bars.py`, `src/bt_api_5paisa/containers/orderbooks.py`, `src/bt_api_5paisa/containers/orders.py`, `src/bt_api_5paisa/containers/positions.py`, `src/bt_api_5paisa/containers/symbols.py`, `src/bt_api_5paisa/containers/tickers.py`, `src/bt_api_5paisa/containers/trades.py`.
5. **Shard E — CI/Release Workflows, Config, Docs & Test Suite (27 files)**:
   `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `.gitignore`, `LICENSE`, `pyproject.toml`, `README.md`, `docs/iterations/iter01_bughunter_security_audit_plan.md`, `tests/__init__.py`, `tests/conftest.py`, `tests/test_direct_write_provider.py`, `tests/test_endpoints_and_auth.py`, `tests/test_iter16_venue_contract.py`, `tests/test_live_route_driver_and_l2.py`, `tests/test_rest_feed_and_websocket.py`, plus all `13` `tests/golden/*` fixtures.

### 1.2 Pruned False Positives (Discarded After Live Probe Verification)
1. **Calling `container.freeze()` prior to `init_data()` / `get_all_data()` / `copy.deepcopy()`**: Verified via live Python probe across all 9 `FivePaisa*Data` classes (`AutoInitMixin.freeze()` initializes before freezing and supports `deepcopy` cleanly).
2. **Strict `row["OrderRequesterCode"] == account_id` filtering when `account_id == "5paisa-default"`**: Default `account_id` is `"5paisa-default"` whereas 5paisa payloads report numeric `ClientCode` / `OrderRequesterCode` (e.g. `"59999999"`). Filtering compares against `self._feed.client_code` only when both row client code and authenticated `client_code` are non-empty.
3. **`V4/Margin` `MarginUtilized` + `MarginBlockedForPendingOrders` & WCF numeric JSON `Price`**: Verified against `tests/golden/margin_v4.json` and WCF `DataContractJsonSerializer` wire contract.

---

## 2. Confirmed Findings & Atomic Remediation Checklist (`OCR-01` .. `OCR-10`)

- [x] **OCR-01 (`9ee6d07` — High / Security — Pre-`.strip()` Control-Character Bypass, Path-Template Traversal & Scheme-Specific URL Validation)**
  - **Fix**: Validated raw strings for control characters *before* `.strip()`; bound `expected_scheme` (`"https"` vs `"wss"`) in `validate_5paisa_environment_url()` and validated OAuth `redirect_url` scheme/credentials/fragments; enforced single-segment path-parameter sanitization in `FivePaisaExchangeData.get_rest_path()`.

- [x] **OCR-02 (`c58f180` — High / Correctness & Security — String/Bool `RMSResponseCode` Bypass, `raw_decode` Exception Extraction & Bare 3-Part JWT Redaction)**
  - **Fix**: Parsed `RMSResponseCode` via non-bool `_parse_rms_code()` so `"-15"` and `-15` are classified identically; added `_BARE_JWT_RE` to `redact_5paisa_sensitive_data()`; switched `extract_5paisa_error_from_exception()` to `json.JSONDecoder().raw_decode()`.

- [x] **OCR-03 (`1913f23` — High / Correctness & DoS — Feed `normalize_func` Container Freezing, Fail-Closed `make_order` Parsing & Bounded `to_decimal`)**
  - **Fix**: Initialized and `.freeze()`-locked all containers inside `feeds/stock.py` `normalize_func` callbacks; added `parse_strict_bool()` / `parse_strict_int()` and fail-closed `make_order()` side/type/quantity validation; bounded `to_decimal()` input length (`<= 64`) and exponent/magnitude (`<= 28`).

- [x] **OCR-04 (`a404f1f` — High / OMS Write Safety — `DisClosedQty` Preservation, Duplicate Active `client_order_id` & Terminal/Cross-Symbol/Overfill Guards)**
  - **Fix**: Extracted both `DisQty` and `DisClosedQty`; used `parse_strict_bool` in `venue_extensions`; rejected duplicate active `(account_id, client_order_id)`, cross-symbol amends, terminal amends/cancels, `shares_int < filled_shares`, and `new_price` on `MARKET`/`STOP_MARKET` orders before wire I/O.

- [x] **OCR-05 (`9c2ee19` — High / Paper Accounting — Short-Sell Collateral Conservation, `STOP_LIMIT`/`STOP_MARKET` Trigger Engine & Bounded Paper History)**
  - **Fix**: Implemented conserved double-entry short collateral locking and short-cover PnL settlement; implemented `STOP_LIMIT` / `STOP_MARKET` trigger state transitions on `place_order`, `amend_order`, and `seed_ticker`; enforced duplicate active `client_order_id` & cross-symbol checks and bounded paper order/fill retention (`MAX_PAPER_HISTORY = 10_000`).

- [x] **OCR-06 (`b10da25` — Medium / Transport Lifecycle — Pre-Wire 23:59 IST Token Expiry Gate, Lazy `AsyncHttpEngine`, Option Validation & Context Managers)**
  - **Fix**: Validated `timeout_sec` and `max_read_retries` strictly; lazily instantiated `_async_http_engine` on first `async_request()` and added `__enter__`/`__exit__`/`__aenter__`/`__aexit__`; failed closed before wire entry when `include_authorization=True` and the token has expired past `23:59:59 IST` or JWT `exp`.

- [x] **OCR-07 (`3722355` — Medium / Driver Lifecycle — Borrowed `feed` Ownership, Closed-Driver Guards, Cross-Client Row Filtering & Bounded `_bars` LRU)**
  - **Fix**: Tracked `self._owns_feed = feed is None` so `close()` only disconnects driver-owned feeds; added `self._ensure_open()` to all public seeding/subscription methods; bounded `self._bars` as an `OrderedDict` LRU (`_MAX_SNAPSHOT_CACHE = 512`); filtered out mismatched `ClientCode` / `OrderRequesterCode` rows.

- [x] **OCR-08 (`1b84d55` — Medium / WebSocket — Canonical Reconnect Subscription Set & Sub-Second `A -> B -> A` / BBO Dedup Keys)**
  - **Fix**: Reconstructed reconnect subscription frames directly from canonical `self._subscribed_keys`; suppressed exact adjacent duplicate wire payloads per symbol/order while incorporating stream epoch + sequence into emitted `dedup_key` so real `A -> B -> A` and pure BBO ticks are never dropped.

- [x] **OCR-09 (`d22d120` — Medium / Containers — `DisClosedQty`, Zero-Holding `"NET"` Side, Bar `close_time` / OHLC Integrity & Depth `sequence`)**
  - **Fix**: Extracted `disclosed_qty` in `FivePaisaOrderData` and canonicalized whitespace `ScripCode`; set `position_side = "NET"` when Demat holding `qty == 0`; added `bar_period` `close_time` computation and OHLC extrema clamping/validation in `FivePaisaBarData`; extracted optional `sequence` in `FivePaisaOrderBookData`.

- [x] **OCR-10 (`ce3515b` — Low / Packaging & CI/CD — PEP 562 Lazy `__init__.py`, GitHub Actions 1.x & Least-Privilege Hardening, `.gitignore` & MIT `LICENSE`)**
  - **Fix**: Refactored `src/bt_api_5paisa/__init__.py` to PEP 562 lazy exports (`__getattr__` + `__dir__` + `TYPE_CHECKING`); hardened `ci.yml` and `release.yml` for `bt_api_base>=1.0.0,<2.0.0`, `src/` layout, strict `mypy`/`ruff`/`pytest -W error::ResourceWarning`, and least-privilege permissions; expanded `.gitignore` and added root MIT `LICENSE`.
