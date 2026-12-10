# Iteration 01 — `bt_api_5paisa` BugHunter & Defensive Security Audit Plan

- **Repository**: `bt_api_5paisa` (`5PAISA___STK`, Indian 5paisa Xstream L1 Venue Provider)
- **Branch**: `dev` (baseline commit `4cf74dd`, `main` untouched at `f0a3309`)
- **Audit Methodologies**: `claude-bughunter` (state transitions, concurrency, numeric/cursor boundaries, post-freeze invariants) + `security-audit-skill` (trust boundaries, SSRF/domain isolation, path/query injection, secret redaction, WebSocket DoS & lifecycle)
- **Coverage**: 100% of `src/bt_api_5paisa/` (27 source files) and `tests/` (7 test modules + 13 golden fixtures)
- **Completion Status**: **10/10 Completed (`BHS-01..BHS-10`, commits `181553e..d110cef`)** — `24 passed` L1+L2 / `23 passed, 1 skipped` pure L1+L0 (`pytest -W error::ResourceWarning`), `0` `ruff` issues, `0` strict `mypy` errors across 34 Python files.

---

## 1. System Context, Trust Boundaries & Verified Non-Issues

### 1.1 Trust Boundaries Audited
1. **Outbound HTTP / WebSocket Sinks (`endpoints.py`, `feeds/request_base.py`, `websocket.py`)**:
   - Carries high-value Demat trading credentials (`Authorization: Bearer <access_token>`, WCF `head.key` / `head.Key`, `EncryKey`, `PIN`, `TOTP`, `RequestToken`, and WebSocket query `?Value1=<access_token>|<client_code>`).
   - Must never transmit live credentials to non-`5paisa.com` hosts or allow path/query injection in URL templates.
2. **Untrusted Wire Responses & Error Envelopes (`errors.py`, `containers/*`, `instrument_rules.py`)**:
   - WCF endpoints return mixed-case JSON envelopes, empty-cut `Status == 1` messages, `head.status == "-1"` ambiguous server errors, or HTTP 200 XHTML `"Request Error"` bodies.
   - Must never leak echoed tokens/keys into `UnifiedError.context`, misattribute mismatched rows across symbols, or lose data after `AutoInitMixin.freeze()`.
3. **Single-Attempt Write Safety & Local Paper Ledger (`direct_write_provider.py`, `_paper_mixin.py`, `live_route_driver.py`)**:
   - Must enforce single-use `WriteAdmissionGrant`, never convert invalid/negative limit prices into live market orders (`Price=0`), preserve stop-loss triggers across partial amends, and maintain exact INR margin locks and monotonic fill cursors.

### 1.2 Pruned False Positives (Verified Intentional Invariants)
- **`V4/Margin` `MarginUtilized` vs `MarginBlockedForPendingOrders` (`containers/_helpers.py:142`)**: Verified against `tests/golden/margin_v4.json` (`Ledgerbalance=250000 + Collateral=50000 + FundsPayln=10000 - MarginUtilized=34500.5 == NetAvailableMargin=275499.5`). 5paisa's `MarginUtilized` already includes `MarginBlockedForPendingOrders` (`12500.0`); summing them would double-count used margin.
- **WCF JSON Numeric `Price` / `StopLossPrice` Wire Type (`feeds/stock.py:372, 453`)**: `bt_api_base`'s `BodyCodec` serializes raw `Decimal` instances as JSON strings, whereas 5paisa WCF `DataContractJsonSerializer` expects JSON numbers (`0` or decimal float) for `Price` and `StopLossPrice`. Keeping JSON numeric serialization after strict `Decimal` sign and tick-alignment validation preserves WCF wire compatibility.

---

## 2. Prioritized Verified Findings & Atomic Remediation Checklist

- [x] **BHS-01 (`181553e` — High / Security — SSRF Live Domain Allowlist, `ScripMaster` Segment Injection & Historical Date Validation)**
  - **Evidence**:
    - `src/bt_api_5paisa/endpoints.py:113-121`: `validate_5paisa_environment_url` only blocked `*.5paisa.local` when `environment == "live"`, permitting arbitrary external/internal `https://` or `wss://` hosts (credential exfiltration / SSRF) and permitting unexpected query/fragment components on base URLs.
    - `src/bt_api_5paisa/feeds/request_base.py:374-386`: `fetch_public_scrip_master` interpolated `segment` directly into the URL path without checking the official segment allowlist (`All`, `nse_eq`, `bse_eq`, `nse_fo`, `bse_fo`, `mcx_fo`, `ncdex_fo`), bypassed `RateLimiter`, and read unbounded response bodies.
    - `src/bt_api_5paisa/feeds/stock.py:246-256`: `_build_historical_params` sliced `[:10]` on string dates without validating `YYYY-MM-DD` format or `from <= end` ordering.
  - **Fix (`181553e`)**: Enforced `host == "5paisa.com" or host.endswith(".5paisa.com")` + default TLS port `443` + zero query/fragment/userinfo in `live` mode; validated `segment` against `_CANONICAL_SCRIP_MASTER_SEGMENTS`, acquired `RateLimiter`, and capped CSV payload size (`MAX_SCRIP_MASTER_CSV_BYTES = 64 MiB`); enforced strict `YYYY-MM-DD` parsing and `from <= end` validation in `_build_historical_params`.

- [x] **BHS-02 (`7e543aa` — High / Security — Secret Redaction in `FivePaisaErrorTranslator.context` & Query/Repr Scrubbing)**
  - **Evidence**:
    - `src/bt_api_5paisa/errors.py:60-65, 81-89, 297-305`: `FivePaisaErrorTranslator.translate` stored unredacted `context={"raw_response": dict(raw_error)}`, exposing echoed `AccessToken`, `RequestToken`, `RefreshToken`, `EncryKey`, `PIN`, `TOTP`, or `Key`. `redact_5paisa_sensitive_data` also missed URL query parameters (`RequestToken=`, `AccessToken=`, `RefreshToken=`, `VendorKey=`) and single-quoted Python dict `repr` fields.
  - **Fix (`7e543aa`)**: Added recursive `redact_5paisa_mapping()` for `UnifiedError.context["raw_response"]` and extended `redact_5paisa_sensitive_data` to scrub query parameters, `Value1=`, bare 3-part JWTs, and single/double-quoted secret fields.

- [x] **BHS-03 (`56b2dee` — High / BugHunter — Negative/Zero Amend Limit Price Turning into Live Market Order & Stop-Loss Reset)**
  - **Evidence**:
    - `src/bt_api_5paisa/direct_write_provider.py:482-498, 535-610` & `src/bt_api_5paisa/feeds/stock.py:370-374, 451-456`: Python's `Decimal("-2945.00") % Decimal("0.05") == Decimal("0")`, and `_send_amend_order` lacked `new_price <= 0` validation. Passing a negative or zero `new_price` on a limit order hit `float(px_dec) if px_dec > 0 else 0`, sending `"Price": 0` (converting the limit order into a live **MARKET** order), while partial amends on `STOP_LIMIT`/`STOP_MARKET` orders reset `StopLossPrice` and `DisQty` to `0`.
  - **Fix (`56b2dee`)**: Rejected negative prices/stops in `_validate_price_against_spec` and `stock.py:place_order`/`modify_order`, rejected `new_price <= 0` in `_send_amend_order`, required positive `eff_price` for limit/stop-limit amends, and preserved prior/remote `stop_loss_price` & `disclosed_quantity` across partial amends.

- [x] **BHS-04 (`94b8365` — High / BugHunter — `RateLimiter` Glob Overlap Throttling Orders 12x & Post-Wire WCF XHTML Classification)**
  - **Evidence**:
    - `src/bt_api_5paisa/feeds/request_base.py:86-128`: `bt_api_base.rate_limiter.RateLimiter` acquires tokens from **every** matching rule (`fnmatch.fnmatch`). Because `"/VendorsAPI/Service1.svc/*"` matched `"/VendorsAPI/Service1.svc/V1/PlaceOrderRequest"`, order writes were throttled by `5paisa_other_apis_50_rpm` (`50/min`) instead of the official `600/min` (`10/s`) order budget.
    - `src/bt_api_5paisa/direct_write_provider.py:424-452`: When 5paisa WCF returned HTTP 200 XHTML `"<html>...Request Error...</html>"`, `HttpEngine` raised `json.JSONDecodeError` post-wire, resulting in error code `"JSONDecodeError"` rather than `"5P_WCF_REQUEST_ERROR"`.
  - **Fix (`94b8365`)**: Split non-order endpoint globs (`/VendorsAPI/Service1.svc/V1/*[!t]`, `/VendorsAPI/Service1.svc/V[234]/*`, `/VendorsAPI/Service1.svc/[!V]*`) with `5paisa_global_ceiling = 100/s` so `*OrderRequest` uses its dedicated `10/s` + `600/min` buckets; classified post-wire `json.JSONDecodeError` / `UnicodeError` as `5P_WCF_REQUEST_ERROR` (`WriteStatus.EXECUTION_UNKNOWN`, 0 retries).

- [x] **BHS-05 (`cccf645` — High / BugHunter — Headless TOTP Refresh Logic Inversion, JWT `iat` Prior-Day Expiry & Thread-Safe Session State)**
  - **Evidence**:
    - `src/bt_api_5paisa/typed_ports.py:72-78`: `FivePaisaAccountSessionAdapter.refresh_and_bump()` checked `has_totp_credentials() and has_exchangeable_token()`. Since `has_exchangeable_token()` required `request_token` to already exist, headless TOTP login (`TOTPLogin` -> `GetAccessToken`) failed when starting without a `request_token`.
    - `src/bt_api_5paisa/auth.py:101-133` & `src/bt_api_5paisa/feeds/request_base.py:210-212, 249-296`: `__init__` stamped `_token_issued_at_utc = datetime.now(UTC)` ignoring JWT `iat` claims from a prior IST day (past 23:59 IST expiry), and session getters/wire builders read `_credential_binding` and `_token_issued_at_utc` without `_session_lock`.
  - **Fix (`cccf645`)**: Added `has_headless_totp_session_credentials()` / `feed.has_headless_totp_session()`, fixed `refresh_and_bump()` branching with `threading.RLock`, honored JWT `iat` in `extract_jwt_issued_at_utc()` & `is_token_expired_by_ist_day_end()`, and synchronized all `_credential_binding` / `_token_issued_at_utc` reads under `self._session_lock`.

- [x] **BHS-06 (`c12a243` — High / BugHunter — Local Paper Ledger Margin Double-Spend on Failed Amend, `lots` Unit Accounting & Market Buy Guard)**
  - **Evidence**:
    - `src/bt_api_5paisa/_paper_mixin.py:90-108, 250-405`: (1) `_paper_amend_order` released the existing order's margin lock *before* checking `bal["free"] < required`, leaving the still-`OPEN` order unlocked when the amend was rejected; (2) `_paper_amend_order` and `_apply_paper_fill_locked` failed to multiply `lots` by `spec.lot_size` and failed to validate `new_quantity > 0` / lot alignment / BBO crossing after amend; (3) `MARKET` `BUY` orders bypassed margin checks (driving `bal["free"]` negative) or rested `OPEN` with `price=None` when unpriced.
  - **Fix (`c12a243`)**: Computed atomic `(bal["free"] + old_locked) >= required` delta before mutating locks so failed amends leave the original lock intact; multiplied `lots` by `spec.lot_size` across place, amend, and fill settlement; enforced margin and reference/seeded-price checks on `MARKET` orders; matched resting paper orders immediately when an amended price crosses the seeded BBO.

- [x] **BHS-07 (`7b3f64e` — High / BugHunter — Container Cross-Symbol `rows[0]` Fallback & Post-`freeze()` `tuple` Data Loss)**
  - **Evidence**:
    - `src/bt_api_5paisa/containers/tickers.py:47-72, 189`, `_helpers.py:107`, `bars.py:34-40`, `orders.py:113-137`, `positions.py:33-55`, `trades.py:33-52`: (1) `extract_5paisa_quote_row` fell back to `rows[0]` when `target_symbol` was missing from `MarketFeed`, contaminating `target_symbol` with a different stock's price; (2) container extractors checked `isinstance(..., list)` instead of `isinstance(..., list | tuple)`, causing post-`freeze()` calls (such as `ticker.extract_decimals_inr()`) to return `None` / `{}`.
  - **Fix (`7b3f64e`)**: Returned `{}` whenever an explicit target selector (`target_symbol`, `target_order_id`, `target_scrip_code`, `target_fill_id`) does not match any row; accepted `list | tuple` across all container and feed extractors so frozen containers remain 100% functional.

- [x] **BHS-08 (`ab6ec8b` — High / BugHunter — `fetch_fills` Cursor Replay Loop, Hardcoded `"N:C:2885"` Order Attribution & `get_order` Tracking)**
  - **Evidence**:
    - `src/bt_api_5paisa/live_route_driver.py:678-696, 766-810, 892-926`: (1) `fetch_fills` sorted `fill_id` lexicographically (`"10" < "9"`) while `is_fill_after_cursor` compared numeric IDs as integers (`10 > 9`), causing infinite fill replay when `next_cursor` landed on `"9"`, and missing `ExchangeTradeTime` used moving `datetime.now(UTC)`; (2) `fetch_open_orders`, `direct_write_provider._send_cancel_order`, and `FivePaisaOrderStream` fell back to `"N:C:2885"` (RELIANCE) when `ScripCode` was missing/invalid; (3) `get_order`'s `V4/OrderBook` branch dropped `strategy_id`/`client_order_id` and skipped `_record_tracked_order`.
  - **Fix (`ab6ec8b`)**: Unified fill ordering and cursor comparison with `fill_cursor_sort_key(exec_ms, fill_id)` and deterministic epoch-0 fallback on missing/sentinel `ExchangeTradeTime`; removed all `"N:C:2885"` order fallbacks; updated `get_order`'s `V4/OrderBook` branch to preserve metadata and record confirmed `ExchOrderID`.

- [x] **BHS-09 (`ce5b9bc` — Medium / Security & Lifecycle — WebSocket Frame Size Cap, `FivePaisaOrderStream` Parity & Clean Shutdown)**
  - **Evidence**:
    - `src/bt_api_5paisa/websocket.py:194-289, 368-376, 497-633`: Both WS streams lacked an incoming frame byte cap (JSON DoS) and trusted-host allowlist; `FivePaisaOrderStream` ignored `connect_network=True` in `start()`, lacked `unsubscribe()` / `mark_reconciled()`, and failed to validate negative/bool `after_sequence` or `limit < 1` in `poll_events()`; `FivePaisaMarketStream` hardcoded `session_generation=1` and `stop()` did not join `_ws_thread`.
  - **Fix (`ce5b9bc`)**: Enforced `MAX_5PAISA_WS_FRAME_BYTES = 1_048_576` and `*.5paisa.com` / `*.5paisa.local` WSS host allowlist; brought `FivePaisaOrderStream` to full lifecycle parity (`connect_network=True` loop, `unsubscribe()`, `mark_reconciled()`, `recovery_required`, strict `poll_events()` validation); added configurable `session_generation` on `FivePaisaMarketStream` and bounded worker-thread join on `stop()`.

- [x] **BHS-10 (`d110cef` — Medium / BugHunter — `ScripMaster` `"FINANCE"`/`"INSURANCE"` False Option Right & Canonical `FivePaisaSymbolData` Target Lookup)**
  - **Evidence**:
    - `src/bt_api_5paisa/instrument_rules.py:98-107`: `_detect_option_right` checked `" " in up_name and (up_name.endswith(" CE") or up_name.endswith("CE"))`, misclassifying Cash equities/Futures ending in `"CE"`/`"PE"` (e.g. `"BAJAJ FINANCE"`, `"HDFC LIFE INSURANCE"`) as Call/Put options.
    - `src/bt_api_5paisa/containers/symbols.py:24-95`: `FivePaisaSymbolData` ignored segment prefixes in `target_scrip_code` (e.g. `"N:D:43899"`) and silently initialized `symbol_name=""` when a target scrip was missing.
  - **Fix (`d110cef`)**: Restricted option-right detection to derivative segments (`ExchType in {"D", "U", "M"}`) with non-futures `CpType`, requiring standalone `" CE"` / `" PE"` suffixes when `CpType` is blank; supported canonical `<EXCH>:<EXCH_TYPE>:<SCRIP_CODE>` in `FivePaisaSymbolData(target_scrip_code=...)` and raised `MalformedPayloadError` when no valid scrip row matches.
