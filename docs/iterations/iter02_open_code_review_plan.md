# Iteration 02 — `bt_api_5paisa` Alibaba Open Code Review Delegate Plan

- **Repository**: `bt_api_5paisa` (`5PAISA___STK`, Indian 5paisa Xstream L1 Venue Provider)
- **Branch**: `dev` (baseline commit `05d6092`, `main` untouched at `f0a3309`)
- **Review Engine**: Alibaba Open Code Review (`alibaba/open-code-review`) Delegation Mode (`ocr delegate preview --from main --format json` + `ocr delegate rule --format json` + 100% full-repository line-by-line inspection & live Python verification probes)
- **Deterministic Coverage Accounting**:
  - `total_files`: `54` (`28` under `src/` incl. `py.typed`, `20` under `tests/` incl. `13` golden fixtures, `6` root/CI/docs files)
  - `reviewed_files`: `54`
  - `skipped_files`: `0`
  - `coverage_rate`: `100.0%`

---

## 1. File Inventory & Verification Methodology

### 1.1 Shard Inventory (54 / 54 Reviewed)
1. **Shard A — Package Surface, Endpoints, Auth & Errors (8 files)**:
   `src/bt_api_5paisa/__init__.py`, `src/bt_api_5paisa/py.typed`, `src/bt_api_5paisa/manifest.py`, `src/bt_api_5paisa/endpoints.py`, `src/bt_api_5paisa/exchange_data.py`, `src/bt_api_5paisa/auth.py`, `src/bt_api_5paisa/errors.py`, `src/bt_api_5paisa/symbol_codec.py`.
2. **Shard B — Transport, REST Feed, WebSocket & Typed Ports (6 files)**:
   `src/bt_api_5paisa/feeds/__init__.py`, `src/bt_api_5paisa/feeds/request_base.py`, `src/bt_api_5paisa/feeds/stock.py`, `src/bt_api_5paisa/websocket.py`, `src/bt_api_5paisa/typed_ports.py`, `src/bt_api_5paisa/normalization.py`.
3. **Shard C — OMS Write Safety, Route Driver, Paper Ledger & Instrument Rules (4 files)**:
   `src/bt_api_5paisa/direct_write_provider.py`, `src/bt_api_5paisa/live_route_driver.py`, `src/bt_api_5paisa/_paper_mixin.py`, `src/bt_api_5paisa/instrument_rules.py`.
4. **Shard D — Frozen Containers (10 files)**:
   `src/bt_api_5paisa/containers/__init__.py`, `src/bt_api_5paisa/containers/_helpers.py`, `src/bt_api_5paisa/containers/accounts.py`, `src/bt_api_5paisa/containers/bars.py`, `src/bt_api_5paisa/containers/orderbooks.py`, `src/bt_api_5paisa/containers/orders.py`, `src/bt_api_5paisa/containers/positions.py`, `src/bt_api_5paisa/containers/symbols.py`, `src/bt_api_5paisa/containers/tickers.py`, `src/bt_api_5paisa/containers/trades.py`.
5. **Shard E — CI/Release Workflows, Config, Docs & Test Suite (26 files)**:
   `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `.gitignore`, `pyproject.toml`, `README.md`, `docs/iterations/iter01_bughunter_security_audit_plan.md`, `tests/__init__.py`, `tests/conftest.py`, `tests/test_direct_write_provider.py`, `tests/test_endpoints_and_auth.py`, `tests/test_iter16_venue_contract.py`, `tests/test_live_route_driver_and_l2.py`, `tests/test_rest_feed_and_websocket.py`, plus all `13` `tests/golden/*` fixtures.

### 1.2 Pruned False Positives (Discarded After Live Probe Verification)
1. **Calling `container.freeze()` prior to `init_data()` / `get_all_data()` / `copy.deepcopy()`**: Verified via live Python probe across all 9 `FivePaisa*Data` classes (`AutoInitMixin.freeze()` initializes before freezing and supports `deepcopy` cleanly).
2. **Strict `row["OrderRequesterCode"] == account_id` filtering when `account_id == "5paisa-default"`**: Default `account_id` is `"5paisa-default"` whereas 5paisa payloads report numeric `ClientCode` / `OrderRequesterCode` (e.g. `"59999999"`). Filtering must compare against `self._feed.client_code` only when both row client code and authenticated `client_code` are non-empty.
3. **`V4/Margin` `MarginUtilized` + `MarginBlockedForPendingOrders` & WCF numeric JSON `Price`**: Previously verified against `tests/golden/margin_v4.json` and WCF `DataContractJsonSerializer` wire contract.

---

## 2. Confirmed Findings & Atomic Remediation Checklist (`OCR-01` .. `OCR-10`)

- [ ] **OCR-01 (High / Security — Pre-`.strip()` Control-Character Bypass, Path-Template Traversal & Scheme-Specific URL Validation)**
  - **Evidence**:
    - `src/bt_api_5paisa/auth.py:67, 139-191, 279-357` & `src/bt_api_5paisa/feeds/request_base.py:424, 520-532`: Callers invoke `.strip()` *before* `validate_no_control_chars()`, silently stripping leading/trailing `\r`, `\n`, `\t`, and ASCII control characters (`0x00..0x1f`) from tokens, keys, and segments instead of rejecting malformed inputs.
    - `src/bt_api_5paisa/endpoints.py:98-137` & `auth.py:271-287`: `validate_5paisa_environment_url()` accepts `{"https", "wss"}` interchangeably without enforcing `https` on REST/OAuth/ScripMaster vs `wss` on WebSocket URLs; `build_oauth_login_url()` does not validate `redirect_url` scheme (`https`/`http`) or reject embedded credentials/fragments.
    - `src/bt_api_5paisa/exchange_data.py:134-141`: `FivePaisaExchangeData.get_rest_path()` interpolates `**params` via `path.format(**params)` without blocking `/`, `\`, `..`, `?`, `#`, `%`, or control characters.
  - **Fix**: Validate raw strings for control characters *before* `.strip()`; bind `expected_scheme` (`"https"` vs `"wss"`) in `validate_5paisa_environment_url()` and validate OAuth `redirect_url`; enforce single-segment path-parameter sanitization in `FivePaisaExchangeData.get_rest_path()`.

- [ ] **OCR-02 (High / Correctness & Security — String/Bool `RMSResponseCode` Bypass, `raw_decode` Exception Extraction & Bare 3-Part JWT Redaction)**
  - **Evidence**:
    - `src/bt_api_5paisa/errors.py:173, 178, 281`: `isinstance(rms_raw, int | float) and int(rms_raw) < 0` fails when WCF serializes negative `RMSResponseCode` as a string (e.g. `"-15"` `"Exchange is closed."`), causing `is_5paisa_payload_success()` to return `True` on a rejected order, and fails to exclude `bool`.
    - `src/bt_api_5paisa/errors.py:60-72, 107-115`: `redact_5paisa_sensitive_data()` lacks a bare 3-part JWT pattern (`eyJ...`), leaving standalone JWTs unredacted when `binding` is `None` (e.g. in `FivePaisaErrorTranslator.translate()`).
    - `src/bt_api_5paisa/errors.py:298-305`: `extract_5paisa_error_from_exception()` uses `json.loads(stripped[idx:])`, failing with `Extra data` whenever `RequestFailedError` includes trailing text after the JSON object.
  - **Fix**: Parse `RMSResponseCode` via non-bool integer/Decimal helper (`_parse_rms_code`) so `"-15"` and `-15` are handled identically; add `_BARE_JWT_RE` to `redact_5paisa_sensitive_data()`; use `json.JSONDecoder().raw_decode()` in `extract_5paisa_error_from_exception()`.

- [ ] **OCR-03 (High / Correctness & DoS — Feed `normalize_func` Container Freezing, Fail-Closed `make_order` Parsing & Bounded `to_decimal`)**
  - **Evidence**:
    - `src/bt_api_5paisa/feeds/stock.py:194-765`: Verified via live probe that `feed.get_tick(...).get_data()[0]` returns uninitialized, unfrozen containers (`_frozen is None`, `has_been_init_data is False`).
    - `src/bt_api_5paisa/feeds/stock.py:434-468`: `make_order()` silently defaults unknown/misspelled `order_type` strings (e.g. `"sll-limit"`) to `"BUY"`, truncates fractional `volume` via `int(to_decimal(...))`, and uses `bool(...)` on `is_intraday`/`is_mtf` (`bool("false") == True`).
    - `src/bt_api_5paisa/normalization.py:113-141`: `to_decimal()` accepts huge exponents (`"1e9999999"`) and unbounded string lengths, risking CPU/memory stalls on downstream `int(dec)` or `dec % tick_size`.
  - **Fix**: Initialize and `.freeze()` all containers inside `feeds/stock.py` `normalize_func` callbacks; add `parse_strict_bool()` / `parse_strict_int()` and fail-closed `make_order()` side/type/quantity validation; cap `to_decimal()` input length (`<= 64`) and exponent magnitude (`<= 28`).

- [ ] **OCR-04 (High / OMS Write Safety — `DisClosedQty` Preservation, Duplicate Active `client_order_id` & Terminal/Cross-Symbol/Overfill Guards)**
  - **Evidence**:
    - `src/bt_api_5paisa/direct_write_provider.py:293, 853` vs `tests/golden/order_book_v4.json:18`: Official `V4/OrderBook` uses `"DisClosedQty"` (capital `C`), while `direct_write_provider.py` only reads `"DisQty"`, resetting disclosed quantity to `0` on `OrderBook`-resolved amends.
    - `src/bt_api_5paisa/direct_write_provider.py:678-683`: `_send_place_order()` uses `bool(ext["is_intraday"])` / `bool(ext.get("is_mtf", False))` (`bool("false") == True`) and permits duplicate active `(account_id, client_order_id)` orders.
    - `src/bt_api_5paisa/direct_write_provider.py:739-870, 960-1005`: `_send_amend_order()` lacks cross-symbol mismatch checks, terminal-order checks, `shares_int < filled_shares` checks, and `MARKET`/`STOP_MARKET` `new_price` rejection; `_send_cancel_order()` lacks pre-wire terminal-order rejection when tracked/remote state is already terminal.
  - **Fix**: Read both `DisQty` and `DisClosedQty`; use `parse_strict_bool` in `venue_extensions`; reject duplicate active `(account_id, client_order_id)`, cross-symbol amends, terminal amends/cancels, `shares_int < filled_shares`, and `new_price` on `MARKET`/`STOP_MARKET` orders before wire I/O.

- [ ] **OCR-05 (High / Paper Accounting — Short-Sell Collateral Conservation, `STOP_LIMIT`/`STOP_MARKET` Trigger Engine & Bounded Paper History)**
  - **Evidence**:
    - `src/bt_api_5paisa/_paper_mixin.py:184, 427`: Naked `SELL` paper orders lock zero margin and credit full sale notional directly to `bal["free"]`, inflating `total = free + locked` equity out of thin air.
    - `src/bt_api_5paisa/_paper_mixin.py:310-335, 365-505`: `STOP_LIMIT` and `STOP_MARKET` orders ignore `stop_price` (either filling immediately before trigger or resting forever with `price=None`), and `_paper_orders` / `_paper_fills` have no capacity bound, duplicate active `client_order_id` check, or cross-symbol amend/cancel check.
  - **Fix**: Implement conserved double-entry short collateral locking and short-cover PnL settlement; implement `STOP_LIMIT` / `STOP_MARKET` trigger state transitions on `place_order`, `amend_order`, and `seed_ticker`; enforce duplicate active `client_order_id` & cross-symbol checks and bounded paper order/fill retention.

- [ ] **OCR-06 (Medium / Transport Lifecycle — Pre-Wire 23:59 IST Token Expiry Gate, Lazy `AsyncHttpEngine`, Option Validation & Context Managers)**
  - **Evidence**:
    - `src/bt_api_5paisa/feeds/request_base.py:187-244, 315-326`: `__init__` accepts non-positive/NaN/bool `timeout_sec` and negative/bool `max_read_retries`, eagerly creates `AsyncHttpEngine` even for sync-only callers (never closed by `disconnect()`), and lacks `with` / `async with` context manager methods.
    - `src/bt_api_5paisa/feeds/request_base.py:385-470`: `request()` and `async_request()` do not verify `is_token_expired_by_ist_day_end()` when `include_authorization=True`, allowing expired tokens to be sent over the network after `23:59:59 IST`.
  - **Fix**: Validate `timeout_sec` and `max_read_retries` strictly; lazily instantiate `_async_http_engine` on first `async_request()` and add `__enter__`/`__exit__`/`__aenter__`/`__aexit__`; fail closed before wire entry when `include_authorization=True` and the token has expired past `23:59:59 IST` or JWT `exp`.

- [ ] **OCR-07 (Medium / Driver Lifecycle — Borrowed `feed` Ownership, Closed-Driver Guards, Cross-Client Row Filtering & Bounded `_bars` LRU)**
  - **Evidence**:
    - `src/bt_api_5paisa/live_route_driver.py:173, 932-938`: `close()` unconditionally disconnects injected `feed` instances (`_owns_feed` not tracked).
    - `src/bt_api_5paisa/live_route_driver.py:222, 314-441`: `self._bars` is an unbounded `dict`, and `subscribe_symbols_batch`, `seed_*`, and `load_scrip_master_specs` omit `self._ensure_open()`.
    - `src/bt_api_5paisa/live_route_driver.py:591, 675, 815`: Remote portfolio/order/trade loops do not skip rows carrying a foreign `ClientCode` / `OrderRequesterCode` when `self._feed.client_code` is set.
  - **Fix**: Track `self._owns_feed = feed is None` so `close()` only disconnects driver-owned feeds; add `self._ensure_open()` to all public driver methods; bound `self._bars` as an `OrderedDict` LRU (`_MAX_SNAPSHOT_CACHE`); filter out mismatched `ClientCode` / `OrderRequesterCode` rows.

- [ ] **OCR-08 (Medium / WebSocket — Canonical Reconnect Subscription Set & Sub-Second `A -> B -> A` / BBO Dedup Keys)**
  - **Evidence**:
    - `src/bt_api_5paisa/websocket.py:345-391, 495-503`: `FivePaisaMarketStream` stores raw topic strings in `self._topics` separately from `(method, canonical_symbol)` in `self._subscribed_keys`; unsubscribing via a different alias (e.g. subscribe `"NSE:2885"`, unsubscribe `"N:C:2885"`) leaves `"NSE:2885"` in `self._topics` and resurrects it on reconnect.
    - `src/bt_api_5paisa/websocket.py:442, 463, 738`: Ticker `dedup_key` depends only on 1-second `Time` + `last_price` (and depth on `ob_ts_ms`), colliding on sub-second `A -> B -> A` price oscillations and pure BBO changes; adjacent identical duplicate frames are not filtered.
  - **Fix**: Reconstruct reconnect subscription frames directly from canonical `self._subscribed_keys`; suppress exact adjacent duplicate wire payloads per symbol/order while incorporating stream sequence into emitted `dedup_key` so real `A -> B -> A` and BBO ticks are never dropped.

- [ ] **OCR-09 (Medium / Containers — `DisClosedQty`, Zero-Holding `"NET"` Side, Bar `close_time` / OHLC Integrity, Depth `sequence` & Thread-Safe `init_data`)**
  - **Evidence**:
    - `src/bt_api_5paisa/containers/orders.py:175-256`: `FivePaisaOrderData` omits `disclosed_qty` (`DisClosedQty` / `DisQty`) and does not canonicalize integer `ScripCode` strings with whitespace.
    - `src/bt_api_5paisa/containers/positions.py:111`: Zero-quantity Demat holdings (`Quantity == 0`) report `position_side == "LONG"` instead of `"NET"`.
    - `src/bt_api_5paisa/containers/bars.py:113-131` & `orderbooks.py:140-156`: `FivePaisaBarData` sets `close_time == open_time` even when `bar_period` is known and does not clamp/reject invalid OHLC rows; `FivePaisaOrderBookData` leaves `sequence = None` even when `Sequence`/`SeqNo` is present in payload.
  - **Fix**: Extract `disclosed_qty` in `FivePaisaOrderData`; set `position_side = "NET"` when Demat holding `qty == 0`; support optional `bar_period` `close_time` computation and OHLC sanity validation in `FivePaisaBarData`; extract optional `sequence` in `FivePaisaOrderBookData`.

- [ ] **OCR-10 (Low / Packaging & CI/CD — PEP 562 Lazy `__init__.py`, GitHub Actions 1.x & Least-Privilege Hardening, `.gitignore` & MIT `LICENSE`)**
  - **Evidence**:
    - `src/bt_api_5paisa/__init__.py:1-78`: Eagerly imports all 11 submodules (`httpx`, containers, driver, WS) on `import bt_api_5paisa`.
    - `.github/workflows/ci.yml:1-42` & `release.yml:1-56`: `ci.yml` installs incompatible `"bt_api_base>=0.15,<1.0"`, runs `ruff check bt_api_5paisa tests` against deleted directory `bt_api_5paisa`, omits `permissions: contents: read`, `persist-credentials: false`, `dev` branch, `ruff format --check`, and `mypy`; `release.yml` omits top-level `permissions: {}` and `persist-credentials: false`.
    - `.gitignore` & `LICENSE`: `.gitignore` misses `.env*`, `*.pem`, `*.key`, `*credentials*.json`, `.mypy_cache/`, `.coverage`; root MIT `LICENSE` is absent.
  - **Fix**: Refactor `src/bt_api_5paisa/__init__.py` to PEP 562 lazy exports (`__getattr__` + `__dir__` + `TYPE_CHECKING`); harden `ci.yml` and `release.yml` for `bt_api_base>=1.0.0,<2.0.0`, `src/` layout, strict `mypy`/`ruff`/`pytest -W error::ResourceWarning`, and least-privilege permissions; expand `.gitignore` and add MIT `LICENSE`.
