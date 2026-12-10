# Iteration 01 — `bt_api_5paisa` BugHunter & Defensive Security Audit Plan

- **Repository**: `bt_api_5paisa` (`5PAISA___STK`, Indian 5paisa Xstream L1 Venue Provider)
- **Branch**: `dev` (baseline commit `4cf74dd`, `main` untouched at `f0a3309`)
- **Audit Methodologies**: `claude-bughunter` (state transitions, concurrency, numeric/cursor boundaries, post-freeze invariants) + `security-audit-skill` (trust boundaries, SSRF/domain isolation, path/query injection, secret redaction, WebSocket DoS & lifecycle)
- **Coverage**: 100% of `src/bt_api_5paisa/` (27 source files) and `tests/` (7 test modules + 13 golden fixtures)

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

- [ ] **BHS-01 (High / Security — SSRF Live Domain Allowlist, `ScripMaster` Segment Injection & Historical Date Validation)**
  - **Evidence**:
    - `src/bt_api_5paisa/endpoints.py:113-121`: `validate_5paisa_environment_url` only blocks `*.5paisa.local` when `environment == "live"`, permitting arbitrary external/internal `https://` or `wss://` hosts (credential exfiltration / SSRF) and permitting unexpected query/fragment components on base URLs.
    - `src/bt_api_5paisa/feeds/request_base.py:374-386`: `fetch_public_scrip_master` interpolates `segment` directly into the URL path without checking the official segment allowlist (`All`, `nse_eq`, `bse_eq`, `nse_fo`, `bse_fo`, `mcx_fo`, `ncdex_fo`), bypasses `RateLimiter`, and reads unbounded response bodies.
    - `src/bt_api_5paisa/feeds/stock.py:246-256`: `_build_historical_params` slices `[:10]` on string dates without validating `YYYY-MM-DD` format or `from <= end` ordering.
  - **Fix**: Enforce `host == "5paisa.com" or host.endswith(".5paisa.com")` in `live` mode and reject query/fragment on base URLs; validate `segment` against `VALID_5PAISA_SCRIP_MASTER_SEGMENTS`, acquire `RateLimiter`, and cap CSV payload size (`MAX_SCRIP_MASTER_CSV_BYTES`); enforce strict `YYYY-MM-DD` parsing and `from <= end` validation in `_build_historical_params`.

- [ ] **BHS-02 (High / Security — Secret Redaction in `FivePaisaErrorTranslator.context` & Query/Repr Scrubbing)**
  - **Evidence**:
    - `src/bt_api_5paisa/errors.py:60-65, 81-89, 297-305`: `FivePaisaErrorTranslator.translate` stores unredacted `context={"raw_response": dict(raw_error)}`, exposing echoed `AccessToken`, `RequestToken`, `RefreshToken`, `EncryKey`, `PIN`, `TOTP`, or `Key`. `redact_5paisa_sensitive_data` also misses URL query parameters (`RequestToken=`, `AccessToken=`, `RefreshToken=`, `VendorKey=`) and single-quoted Python dict `repr` fields.
  - **Fix**: Add recursive `redact_5paisa_mapping()` for `UnifiedError.context["raw_response"]` and extend `redact_5paisa_sensitive_data` to scrub query parameters and single/double-quoted secret fields.

- [ ] **BHS-03 (High / BugHunter — Negative/Zero Amend Limit Price Turning into Live Market Order & Stop-Loss Reset)**
  - **Evidence**:
    - `src/bt_api_5paisa/direct_write_provider.py:482-498, 535-610` & `src/bt_api_5paisa/feeds/stock.py:370-374, 451-456`: Python's `Decimal("-2945.00") % Decimal("0.05") == Decimal("0")`, and `_send_amend_order` lacks `new_price <= 0` validation. Passing a negative or zero `new_price` on a limit order passes tick validation and hits `float(px_dec) if px_dec > 0 else 0`, silently sending `"Price": 0` (converting the limit order into a live **MARKET** order!). Moreover, amending only `new_price` or `new_quantity` on a `STOP_LIMIT`/`STOP_MARKET` order resets `StopLossPrice` and `DisQty` to `0`.
  - **Fix**: Reject `price <= 0` (when specified) and `stop_price < 0` in `_validate_price_against_spec`, `stock.py:place_order`/`modify_order`, and `_send_amend_order`; require positive `eff_price` for non-market amends; preserve prior/remote `SLTriggerRate`/`StopLossPrice` and `DisQty` when not explicitly overridden, and preserve `stop_price` in tracked `OrderSnapshot.venue_extensions`.

- [ ] **BHS-04 (High / BugHunter — `RateLimiter` Glob Overlap Throttling Orders 12x & Post-Wire WCF XHTML Classification)**
  - **Evidence**:
    - `src/bt_api_5paisa/feeds/request_base.py:86-128`: `bt_api_base.rate_limiter.RateLimiter` acquires tokens from **every** matching rule (`fnmatch.fnmatch`). Because `"/VendorsAPI/Service1.svc/*"` matches `"/VendorsAPI/Service1.svc/V1/PlaceOrderRequest"`, order writes are throttled by `5paisa_other_apis_50_rpm` (`50/min`) instead of the official `600/min` (`10/s`) order budget.
    - `src/bt_api_5paisa/direct_write_provider.py:424-452`: When 5paisa WCF returns HTTP 200 XHTML `"<html>...Request Error...</html>"`, `HttpEngine` raises `json.JSONDecodeError` post-wire, resulting in error code `"JSONDecodeError"` rather than `"5P_WCF_REQUEST_ERROR"`.
  - **Fix**: Replace the overly broad `/VendorsAPI/Service1.svc/*` glob with non-order endpoint patterns so `*OrderRequest` endpoints use their dedicated `10/s` + `600/min` buckets; classify post-wire `json.JSONDecodeError` / `UnicodeDecodeError` in `FivePaisaDirectWriteProvider` as `5P_WCF_REQUEST_ERROR` (`WriteStatus.EXECUTION_UNKNOWN`, 0 retries).

- [ ] **BHS-05 (High / BugHunter — Headless TOTP Refresh Logic Inversion, JWT `iat` Prior-Day Expiry & Thread-Safe Session State)**
  - **Evidence**:
    - `src/bt_api_5paisa/typed_ports.py:72-78`: `FivePaisaAccountSessionAdapter.refresh_and_bump()` checks `has_totp_credentials() and has_exchangeable_token()`. Since `has_exchangeable_token()` requires `request_token` to already exist, headless TOTP login (`TOTPLogin` -> `GetAccessToken`) always fails when starting without a `request_token`.
    - `src/bt_api_5paisa/auth.py:101-133` & `src/bt_api_5paisa/feeds/request_base.py:210-212, 249-296`: `__init__` stamps `_token_issued_at_utc = datetime.now(UTC)` ignoring any JWT `iat` claim from a prior IST day (past 23:59 IST expiry), and session getters/wire builders read `_credential_binding` and `_token_issued_at_utc` without `_session_lock`.
  - **Fix**: Add `has_headless_totp_credentials()` (`app_key`, `client_code`, `pin`, `totp`, `encryption_key`, `user_id`), fix `refresh_and_bump()` branching, honor JWT `iat` in `extract_jwt_issued_at_utc()` & `is_token_expired_by_ist_day_end()`, and synchronize session reads/updates with `self._session_lock`.

- [ ] **BHS-06 (High / BugHunter — Local Paper Ledger Margin Double-Spend on Failed Amend, `lots` Unit Accounting & Market Buy Guard)**
  - **Evidence**:
    - `src/bt_api_5paisa/_paper_mixin.py:90-108, 250-405`: (1) `_paper_amend_order` releases the existing order's margin lock *before* checking `bal["free"] < required`, leaving the still-`OPEN` order unlocked when the amend is rejected; (2) `_paper_amend_order` and `_apply_paper_fill_locked` fail to multiply `lots` by `spec.lot_size` and fail to validate `new_quantity > 0` / lot alignment / BBO crossing after amend; (3) `MARKET` `BUY` orders bypass margin checks (driving `bal["free"]` negative) or stay `OPEN` with `price=None` when unpriced, and `LIMIT` orders with `price=None`/`<=0` are not rejected.
  - **Fix**: Validate amend price/quantity/lots before mutating locks and roll back / compute atomic delta margin so rejected amends leave the original lock intact; convert `lots` to shares consistently across place, amend, and fill settlement; enforce margin and reference-price checks on `MARKET` buys and positive price checks on `LIMIT`/`STOP_*` paper orders; match resting paper orders immediately when an amended price crosses the seeded BBO.

- [ ] **BHS-07 (High / BugHunter — Container Cross-Symbol `rows[0]` Fallback & Post-`freeze()` `tuple` Data Loss)**
  - **Evidence**:
    - `src/bt_api_5paisa/containers/tickers.py:47-72, 189`, `_helpers.py:107`, `bars.py:34-40`, `orders.py:113-137`, `positions.py:33-55`, `trades.py:33-52`: (1) `extract_5paisa_quote_row` falls back to `rows[0]` when `target_symbol` is missing from `MarketFeed`, contaminating `target_symbol` with a different stock's price; (2) all 6 container modules check `isinstance(..., list)` instead of `isinstance(..., list | tuple)`, causing post-`freeze()` calls (such as `ticker.extract_decimals_inr()`) to return `None` / `{}`.
  - **Fix**: Return `{}` whenever an explicit target selector (`target_symbol`, `target_order_id`, `target_scrip_code`, `target_fill_id`) does not match any row; accept `list | tuple` across all container extractors so frozen containers remain 100% functional.

- [ ] **BHS-08 (High / BugHunter — `fetch_fills` Cursor Replay Loop, Hardcoded `"N:C:2885"` Order Attribution & `get_order` Tracking)**
  - **Evidence**:
    - `src/bt_api_5paisa/live_route_driver.py:678-696, 766-810, 892-926`: (1) `fetch_fills` sorts `fill_id` lexicographically (`"10" < "9"`) while `is_fill_after_cursor` compares numeric IDs as integers (`10 > 9`), causing infinite fill replay when `next_cursor` lands on `"9"`, and missing `ExchangeTradeTime` uses moving `datetime.now(UTC)`; (2) `fetch_open_orders` and `FivePaisaOrderStream` fall back to `"N:C:2885"` (RELIANCE) when `ScripCode` is missing/invalid; (3) `get_order`'s `V4/OrderBook` branch drops `strategy_id`/`client_order_id` and skips `_record_tracked_order`.
  - **Fix**: Unify fill ordering with `fill_cursor_sort_key(exec_ms, fill_id)` and use a stable epoch fallback when `ExchangeTradeTime` is absent; remove `"N:C:2885"` order fallbacks in favor of tracked-order symbol resolution or skipping invalid instrument rows; update `get_order`'s `V4/OrderBook` branch to preserve metadata and record confirmed `ExchOrderID`.

- [ ] **BHS-09 (Medium / Security & Lifecycle — WebSocket Frame Size Cap, `FivePaisaOrderStream` Parity & Clean Shutdown)**
  - **Evidence**:
    - `src/bt_api_5paisa/websocket.py:194-289, 368-376, 497-633`: Both WS streams lack an incoming frame byte cap (JSON DoS); `FivePaisaOrderStream` ignores `connect_network=True` in `start()`, lacks `unsubscribe()` / `mark_reconciled()`, and fails to validate negative/bool `after_sequence` or `limit < 1` in `poll_events()`; `FivePaisaMarketStream` hardcodes `session_generation=1` and `stop()` does not join `_ws_thread`.
  - **Fix**: Enforce `MAX_5PAISA_WS_FRAME_BYTES = 1_048_576`; add full network loop, `unsubscribe()`, `mark_reconciled()`, and `poll_events()` validation to `FivePaisaOrderStream`; support configurable `session_generation` on `FivePaisaMarketStream` and bounded thread join in `stop()`.

- [ ] **BHS-10 (Medium / BugHunter — `ScripMaster` `"FINANCE"`/`"INSURANCE"` False Option Right & Canonical `FivePaisaSymbolData` Target Lookup)**
  - **Evidence**:
    - `src/bt_api_5paisa/instrument_rules.py:98-107`: `_detect_option_right` checks `" " in up_name and (up_name.endswith(" CE") or up_name.endswith("CE"))`, misclassifying Cash equities/Futures ending in `"CE"`/`"PE"` (e.g. `"BAJAJ FINANCE"`, `"HDFC LIFE INSURANCE"`) as Call/Put options.
    - `src/bt_api_5paisa/containers/symbols.py:24-95`: `FivePaisaSymbolData` ignores segment prefixes in `target_scrip_code` (e.g. `"N:D:43899"`) and silently initializes `symbol_name=""` when a target scrip is missing.
  - **Fix**: Restrict option-right detection to derivative segments (`ExchType in {"D", "U"}`) when `CpType` is not `"XX"`/`"EQ"` and require whitespace-delimited `" CE"` / `" PE"` suffix when `CpType` is blank; support canonical `<EXCH>:<EXCH_TYPE>:<SCRIP_CODE>` in `FivePaisaSymbolData(target_scrip_code=...)` and raise `MalformedPayloadError` if no valid scrip row matches.
