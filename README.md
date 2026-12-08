# sber-acquiring-mock

**Clean-room local acquiring gateway emulator compatible with the public Sberbank Internet Acquiring REST API (`v1.1.13`), built for fast local development, multi-worker runs, and reliable CI.**

> **Disclaimer:** This is an **unofficial clean-room open-source emulator** built strictly from publicly documented OpenAPI specifications for local development and automated testing. It is not affiliated with, endorsed by, or connected to Sberbank. Do not submit real payment card numbers.

---

## Why This Exists

Testing against public acquiring sandboxes frequently breaks local development and CI pipelines:
- The public test gateway schedules **7 hours of daily weekday maintenance windows** (`02:00–06:00`, `09:00–10:00`, `18:00–20:00 MSK`) with no stability guarantee.
- Connecting from headless Linux/Docker containers requires installing domestic root CA certificates (MinCifry / Russian Trusted Root CA).
- Reproducing edge cases (partial captures, partial refunds, session expiry, 3DS challenges, HMAC callback verification, race conditions, and idempotency replays) manually through a browser is slow and flaky.

`sber-acquiring-mock` runs locally in milliseconds with **zero external databases or file locks**, strict gateway validation, crash-safe multi-worker persistence, and full CI control endpoints.

---

## Key Features

- **11 Core Gateway Endpoints** on both **v1 JSON** (`/ecomm/gw/partner/api/v1/*.do`) and **legacy REST** (`/payment/rest/*.do`, supporting both JSON and `application/x-www-form-urlencoded`):
  - `register.do`, `registerPreAuth.do`
  - `deposit.do` (full & partial capture), `reverse.do`, `refund.do` (full & partial refund)
  - `getOrderStatusExtended.do` (lookup by `orderId` or `orderNumber`)
  - `decline.do` + automatic `sessionTimeoutSecs` expiration (`actionCode: -2007`)
  - `paymentOrderBinding.do`, `getBindings.do`, `bindCard.do`, `unbindCard.do`
- **Immutable Fact-File Storage & Multi-Worker Safety:**
  - Stateless request handlers with **zero in-memory state caches** (`--workers N` safe out of the box without Redis, SQLite, or `fcntl` locks).
  - Every transition writes an immutable JSON fact atomically (`orders/<sha256(orderId)>/`, `index/`, `stream/`, `_outbox/`) using POSIX `os.link` or Windows NTFS `os.rename` (validated at startup for process-crash/restart safety across workers without `fsync` overhead per request).
  - Card payment outcomes compete on a single create-once `confirmed.json`, while all post-confirmation balance transitions (`deposit`, `reverse`, `refund`) serialize deterministically in a single ordered CAS sequence (`txn-1.json`, `txn-2.json`, …) with durable embedded `idem_hash` recovery.
  - Hot facts omit `None` fields and offload bulky `orderBundle`/`jsonParams`/metadata and oversized URLs to `meta.json`, keeping every hot JSON file compact (`< 700` B target for NTFS MFT residency and single-write latency; `< 1000` B warning threshold).
  - Transactional file **Outbox** (`outbox_<name>.json` + `try-<n>` + `done` / `stop` + `_outbox/*.ptr`) with fast-path async delivery, cross-worker `sweep()` cursor reconciliation, and automatic intent reconstruction from committed facts.
  - Runs identically in `--ephemeral` CI mode using a disposable temporary directory (and a shared temp directory when `--workers > 1`).
- **Strict Gateway Semantics (`v1.1.13`):**
  - Rejects `null` fields anywhere in JSON payloads and decoded JSON form fields (`SBER_MOCK_STRICT_NULL=true` → `errorCode: "5"`).
  - Enforces merchant credential validation (`userName` + `password`) and cross-merchant isolation.
  - Supports `x-idempotencyKey` deduplication on `register`, `registerPreAuth`, `deposit`, `reverse`, `refund`, `decline`, and `paymentOrderBinding`.
  - Respects `expirationDate` precedence over `sessionTimeoutSecs` and validates `orderBundle.cartItems.items` sums when `itemAmount` is provided.
  - Returns official `v1.1.13` structures for `getOrderStatusExtended.do` (`operations[]` with `type`/`date`/`amount`/`actionCode`) and `getBindings.do` (`bindingStatus: "1"|"0"`, `DD.MM.YY` `creationDate`, `showExpired`).
- **HMAC-SHA256 Signed Webhooks & Retries:**
  - Supports `json` (`X-Callback-Checksum` header), `json_checksum` (header + body `checksum`), and `legacy_hmac` (query params + `checksum`).
  - Supports both default `SBER_MOCK_CALLBACK_URL` and per-order `dynamicCallbackUrl` (with optional `SBER_MOCK_ALLOWED_CALLBACK_HOSTS` allowlist), retries, and 1-click manual resend from `/_ui/`.
  - Callback secrets stay in runtime config only and are never written to disk facts.
- **Hosted Payment & 3DS Pages + Masked Structured Logs:**
  - Neutral browser checkout (`/pp/pay?orderId=...`) with one-click public test card chips, 3-D Secure OTP screen (`/pp/3ds?orderId=...`, code `111111`), and dark Gateway Inspector (`/_ui/`).
  - Headless `/_mock/*` endpoints (optionally gated via `SBER_MOCK_CONTROL_TOKEN` / `SBER_MOCK_CONTROL_API_ENABLED`) to pay, decline, expire, inspect, or reset orders in automated tests.
  - Automatically masks `password`, `cvc`, `secret`, query tokens/userinfo inside URLs, and raw card PANs (`220220******2424`) in logs, storing only non-sensitive card profiles and private hashes on disk.

---

## Screenshots

### Gateway Inspector (`/_ui/`)
![Gateway Inspector UI](docs/screenshots/inspector-ui.png)

### Hosted Sandbox Checkout (`/pp/pay`)
![Hosted Sandbox Checkout](docs/screenshots/checkout-page.png)

### 3-D Secure Challenge (`/pp/3ds`)
![3-D Secure Challenge](docs/screenshots/3ds-challenge.png)

---

## Fact-Store Layout

```text
<SBER_MOCK_DATA_DIR>/sber/
├── orders/<sha256(orderId)>/
│   ├── order.json                 # Immutable registration facts & compact URLs (< 700 B)
│   ├── meta.json                  # Optional bulky orderBundle / jsonParams / metadata / long URLs
│   ├── acs.json                   # Pending 3DS challenge profile (no raw PAN)
│   ├── confirmed.json             # Mutually exclusive payment success | decline | expired
│   ├── txn-1.json ...             # Ordered CAS balance transitions (deposit / reverse / refund)
│   ├── _processing.ptr            # Cleared when order leaves active processing
│   └── outbox_<name>*.json        # Transactional webhook intent, try-<n>, done, stop
├── index/
│   ├── order_number/<sha256>.json # (merchant, orderNumber) -> orderId
│   ├── idempotency/<sha256>.json  # (merchant, endpoint, key) -> cached response
│   ├── binding/<sha256>.json      # bindingId -> maskedPan + non-sensitive card_profile
│   ├── binding_state/<sha256>/    # event_binding-<n>.json (ACTIVE / INACTIVE transitions)
│   └── delivery/<sha256>.json     # deliveryId -> (orderId, outbox_name)
├── stream/
│   └── register/                  # Ordered global stream facts
└── _outbox/
    └── <due_ts>-<hash>-<name>.ptr # Due pointers for cross-worker crash recovery
```

---

## Public Test Cards (from `v1.1.13` public docs)

Test card numbers, expiry dates, CVC codes, and balance behaviors follow the publicly published Sberbank Gateway sandbox documentation (`https://ecomtest.sberbank.ru/doc`).

| Card Number (PAN) | Expiry | CVC | ACS Code | Behavior |
| --- | --- | --- | --- | --- |
| `2202 2050 0001 2424` | `05/35` | `669` | — | MIR 3DS 2.0 Frictionless (instant approve) |
| `2202 2053 0006 8092` | `12/31` | `583` | `111111` | MIR 3DS 2.0 Challenge, **100.00 RUB balance limit** (`10000` minor units; higher fails with `116`) |
| `4006 8009 0096 2514` | `05/30` | `706` | `111111` | VISA 3DS 1.0 Challenge |
| `5469 9801 0004 8525` | `12/31` | `041` | `111111` | MasterCard 3DS 1.0 Challenge |
| `2202 2061 0004 0083` | `12/31` | `061` | — | MIR without 3DS (instant approve) |
| `2202 2060 0027 0541` | `05/28` | `123` | `111111` | MIR Corporate 3DS Challenge |
| `2202 2050 0006 0910` | `06/28` | `810` | `111111` | MIR insufficient funds (`actionCode: 116`) |
| `2202 2021 0759 3166` | `06/22` | `123` | — | MIR expired card (`actionCode: 101`) |

Any other Luhn-valid card number with a future expiry date defaults to instant approval.

---

## Quickstart

### Python (`venv`)

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"

# Persistent mode (immutable per-entity facts under ./data/sber/)
.venv/bin/sber-acquiring-mock

# Multi-worker mode sharing the lock-free fact store
.venv/bin/sber-acquiring-mock --workers 4 --data-dir ./data

# Ephemeral mode for CI / disposable test runs
.venv/bin/sber-acquiring-mock --ephemeral --port 8080
```

Then open the **Gateway Inspector** at [http://127.0.0.1:8080/_ui/](http://127.0.0.1:8080/_ui/).

### Docker

```bash
docker build -t sber-acquiring-mock .
docker run --rm -p 127.0.0.1:8080:8080 \
  -e SBER_MOCK_EPHEMERAL=true \
  -e SBER_MOCK_PUBLIC_BASE_URL=http://127.0.0.1:8080 \
  -e SBER_MOCK_MERCHANTS=test_merchant:test_password \
  sber-acquiring-mock
```

Or use [docker-compose.example.yml](docker-compose.example.yml).

---

## Integration Guide

Point any backend or test suite using the supported **Sberbank Internet Acquiring `v1.1.13` card-acquiring subset** ([official public docs](https://ecomtest.sberbank.ru/doc)) at the mock instead of the remote sandbox:

### 1. Point Your Backend at the Mock
- Replace the gateway base URL (`https://ecomtest.sberbank.ru` or `https://securepayments.sberbank.ru`) with `http://127.0.0.1:8080` (or `http://sber-acquiring-mock:8080` inside Docker Compose).
- Both **v1 JSON** (`/ecomm/gw/partner/api/v1/*.do`) and **legacy REST** (`/payment/rest/*.do`) prefixes are routed identically. Out-of-scope alternative rails (SBP QR, SberPay push, SberSpasibo bonuses, POS lending) are not emulated.
- Configure `SBER_MOCK_MERCHANTS` (default `test_merchant:test_password`) to match your dev/CI `userName` and `password`. Note: the server reads environment variables directly, so when using a `.env` file locally run `set -a; source .env; set +a` before starting.
- **Docker note:** when the backend calls `http://sber-acquiring-mock:8080` over the Docker network while a browser opens `formUrl` on the host machine, set `SBER_MOCK_PUBLIC_BASE_URL=http://127.0.0.1:8080`.

### 2. Configure Webhooks (Optional)
- Set `SBER_MOCK_CALLBACK_URL` to your backend's webhook endpoint (or pass `dynamicCallbackUrl` per order in `register.do` / `registerPreAuth.do`).
- Match `SBER_MOCK_CALLBACK_FORMAT` (`json` | `json_checksum` | `legacy_hmac`) and `SBER_MOCK_CALLBACK_SECRET` with your webhook verifier.

### 3. Headless CI Flow (Parallel-Safe)

```bash
# Use a unique orderNumber per test run so parallel CI suites do not collide
ORDER_NUM="ci-$(date +%s)-$$"

REG_JSON=$(curl -sS -X POST http://127.0.0.1:8080/ecomm/gw/partner/api/v1/register.do \
  -H 'Content-Type: application/json' \
  -d "{\"userName\":\"test_merchant\",\"password\":\"test_password\",\"orderNumber\":\"${ORDER_NUM}\",\"amount\":15000,\"returnUrl\":\"https://shop.local/ok\"}")

ORDER_ID=$(printf '%s' "$REG_JSON" | python3 -c "
import sys, json
d = json.load(sys.stdin)
assert d.get('errorCode') == '0', d
print(d['orderId'])
")

# Force payment completion without a browser (or use /decline or /expire)
curl -sS -X POST "http://127.0.0.1:8080/_mock/orders/${ORDER_ID}/pay" -H 'Content-Type: application/json' -d '{}'

# Verify gateway status (orderStatus: 2 == DEPOSITED)
curl -sS -X POST http://127.0.0.1:8080/ecomm/gw/partner/api/v1/getOrderStatusExtended.do \
  -H 'Content-Type: application/json' \
  -d "{\"userName\":\"test_merchant\",\"password\":\"test_password\",\"orderId\":\"${ORDER_ID}\"}"

# Only call /_mock/reset when your suite owns a dedicated single-tenant mock instance
```

### 4. Strict `v1.1.13` Rules Checklist
- **No `null` values in JSON:** omit optional fields instead of passing `null` (`SBER_MOCK_STRICT_NULL=true` rejects nulls in both JSON bodies and decoded `jsonParams`/`orderBundle` form fields with `errorCode: "5"`).
- **Amounts & expiry:** pass `amount` in minor units (`int > 0`), ensure `orderBundle.cartItems.items[].itemAmount` sums to `amount`, and note that ISO `expirationDate` overrides `sessionTimeoutSecs`.
- **Required fields on bindings:** `paymentOrderBinding.do` requires non-empty `ip` in addition to `mdOrder` and `bindingId`.
- **Idempotent retries:** send header `x-idempotencyKey` on retries of `register.do`, `registerPreAuth.do`, `deposit.do`, `reverse.do`, `refund.do`, `decline.do`, and `paymentOrderBinding.do`.

### 5. Trusted-Network Boundary & Control API Hardening
- `/_mock/*` and `/_ui/` intentionally expose cross-merchant state and reset/override actions for test harnesses. Run only on trusted localhost / private CI networks.
- On shared Docker/CI networks, set `SBER_MOCK_CONTROL_TOKEN` (sent via `X-Mock-Control-Token` or `Authorization: Bearer`) or disable control endpoints altogether via `SBER_MOCK_CONTROL_API_ENABLED=false`.
- Optionally set `SBER_MOCK_ALLOWED_CALLBACK_HOSTS=localhost,127.0.0.1,backend` to restrict `dynamicCallbackUrl` targets.

---

## Verifying Webhook HMAC-SHA256 Checksums

When `SBER_MOCK_CALLBACK_SECRET` is set, the emulator signs callback payloads using sorted `key;value;` pairs:

```python
import hmac
import hashlib

def verify_checksum(params: dict, secret: str, received: str) -> bool:
    keys = sorted(k for k in params if k != "checksum" and params[k] is not None)
    canonical = "".join(f"{k};{params[k]};" for k in keys)
    expected = hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest().upper()
    return hmac.compare_digest(expected, received.strip().upper())
```

---

## Configuration Reference

See [.env.example](.env.example).

| Variable | Default | Description |
| --- | --- | --- |
| `SBER_MOCK_HOST` | `127.0.0.1` | Bind address |
| `SBER_MOCK_PORT` | `8080` | Bind port |
| `SBER_MOCK_PUBLIC_BASE_URL` | `http://127.0.0.1:8080` | Base URL used when generating `formUrl` |
| `SBER_MOCK_DATA_DIR` | `./data` | Root directory for immutable per-entity fact files |
| `SBER_MOCK_EPHEMERAL` | `false` | Use a disposable temporary directory instead of `--data-dir` |
| `SBER_MOCK_STRICT_NULL` | `true` | Reject `null` JSON parameters with `errorCode: "5"` |
| `SBER_MOCK_MERCHANTS` | `test_merchant:test_password` | Comma-separated `user:pass` pairs or JSON merchant definitions |
| `SBER_MOCK_CALLBACK_URL` | *(unset)* | Default webhook URL (overridden by `dynamicCallbackUrl`) |
| `SBER_MOCK_CALLBACK_SECRET` | `test-callback-secret` | Shared HMAC-SHA256 signing secret (never persisted to disk) |
| `SBER_MOCK_CALLBACK_FORMAT` | `json` | `json`, `json_checksum`, or `legacy_hmac` |
| `SBER_MOCK_CALLBACK_RETRIES` | `3` | Maximum webhook delivery attempts |
| `SBER_MOCK_CALLBACK_RETRY_DELAY` | `0.5` | Base backoff delay in seconds between retries |
| `SBER_MOCK_OUTBOX_ATTEMPT_TIMEOUT_SECS` | `10.0` | Timeout before another worker reclaims an unfinished outbox attempt |
| `SBER_MOCK_TTL_ORDERS_SECS` | `86400` | Retention TTL for order directories, streams, and order indexes (`0` disables) |
| `SBER_MOCK_TTL_BINDINGS_SECS` | `2592000` | Retention TTL for card bindings (`0` disables) |
| `SBER_MOCK_TTL_TMP_SECS` | `300` | Cleanup age for abandoned `.tmp` files |
| `SBER_MOCK_ALLOWED_CALLBACK_HOSTS` | *(unset)* | Optional comma-separated host allowlist for `dynamicCallbackUrl` |
| `SBER_MOCK_CONTROL_API_ENABLED` | `true` | Enable or disable `/_mock/*` state/mutation endpoints (health stays on) |
| `SBER_MOCK_CONTROL_TOKEN` | *(unset)* | Optional bearer / `X-Mock-Control-Token` secret protecting `/_mock/*` |
| `SBER_MOCK_LOG_FORMAT` | `pretty` | `pretty` or `json` (masks passwords, CVC, URL tokens, and PANs) |
| `SBER_MOCK_LOG_LEVEL` | `INFO` | Python logging level |

---

## Control API (Headless CI)

| Method & Path | Description |
| --- | --- |
| `GET /_mock/health` | Health check (`{"ok": true, "pid": ..., "storage": "immutable_facts"}`) |
| `GET /_mock/state` | Current orders and bindings snapshot |
| `POST /_mock/orders/{orderId}/pay` | Force-complete payment (optional `{"pan": "..."}`) |
| `POST /_mock/orders/{orderId}/decline` | Force-decline unpaid order (`{"actionCode": 116, "reason": "..."}`) |
| `POST /_mock/orders/{orderId}/expire` | Force-expire unpaid order (`actionCode: -2007` + `declinedByTimeout` callback) |
| `GET /_mock/callbacks` | List outbox callback deliveries and dynamic HMAC checksums |
| `POST /_mock/callbacks/{deliveryId}/resend` | Enqueue and dispatch a new outbox resend intent |
| `POST /_mock/reset` | Clear all persisted order, index, stream, and outbox directories |

---

## Development & Tests

```bash
.venv/bin/pytest -v
```

---

## Roadmap

- **v0.2 — Webhook Chaos Mode:** configurable duplicate deliveries, artificial network delays (testing `returnUrl` vs callback race conditions), out-of-order event delivery, and corrupted HMAC signature injection.
- **Node.js / TypeScript port:** optional zero-dependency TypeScript implementation for JS-only monorepos.

---

## License

[MIT](LICENSE)
