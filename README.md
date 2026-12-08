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
  - Every transition writes an immutable JSON fact atomically (`orders/<sha256(orderId)>/`, `index/`, `stream/`, `_outbox/`) using POSIX `os.link` / Windows NTFS `os.rename`.
  - Mutually exclusive outcomes share a single create-once file (`confirmed.json` for payment/decline/expiry, `final.json` for `deposit` vs `reverse`), while concurrent refunds resolve deterministically via CAS over `refund-<n>.json`.
  - Hot facts omit `None` fields and offload bulky `orderBundle`/`jsonParams`/customer metadata to `meta.json`, keeping every hot JSON file compact (`< 700` B target for NTFS MFT residency and single-write latency; `< 1000` B soft ceiling).
  - Transactional file **Outbox** (`outbox_<name>.json` + `try-<n>` + `done` / `stop` + `_outbox/*.ptr`) with fast-path async delivery and automatic cross-worker crash recovery (`sweep()`).
  - Runs identically in `--ephemeral` CI mode using a disposable temporary directory (and a shared temp directory when `--workers > 1`).
- **Strict Gateway Semantics (`v1.1.13`):**
  - Rejects `null` fields anywhere in JSON payloads (`SBER_MOCK_STRICT_NULL=true` → `errorCode: "5"`).
  - Enforces merchant credential validation (`userName` + `password`) and cross-merchant isolation.
  - Supports `x-idempotencyKey` deduplication on `register`, `registerPreAuth`, `deposit`, `reverse`, and `refund`.
  - Validates `orderBundle.cartItems.items` item sums when `itemAmount` is provided.
- **HMAC-SHA256 Signed Webhooks & Retries:**
  - Supports `json` (`X-Callback-Checksum` header), `json_checksum` (header + body `checksum`), and `legacy_hmac` (query params + `checksum`).
  - Supports both default `SBER_MOCK_CALLBACK_URL` and per-order `dynamicCallbackUrl`, with up to `SBER_MOCK_CALLBACK_RETRIES` retries and 1-click manual resend from `/_ui/`.
  - Callback secrets stay in runtime config only and are never written to disk facts.
- **Hosted Payment & 3DS Pages + Masked Structured Logs:**
  - Neutral browser checkout (`/pp/pay?orderId=...`) with one-click public test card chips, 3-D Secure OTP screen (`/pp/3ds?orderId=...`, code `111111`), and dark Gateway Inspector (`/_ui/`).
  - Headless `/_mock/*` endpoints to pay, decline, expire, inspect, or reset orders in automated tests without a browser.
  - Automatically masks `password`, `cvc`, `secret`, and raw card PANs (`220220******2424`) in logs, and stores only non-sensitive card profile IDs in facts/bindings.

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
│   ├── order.json                 # Immutable registration facts & URLs (< 700 B)
│   ├── meta.json                  # Optional bulky orderBundle / jsonParams / metadata
│   ├── acs.json                   # Pending 3DS challenge profile (no raw PAN)
│   ├── confirmed.json             # Mutually exclusive payment success | decline | expired
│   ├── final.json                 # Mutually exclusive deposit | reverse (first writer wins)
│   ├── refund-1.json ...          # Numerically indexed refunds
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

## Public Test Cards (from `v1.1.13` docs)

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
  -e SBER_MOCK_MERCHANTS=test_merchant:test_password \
  sber-acquiring-mock
```

Or use [docker-compose.example.yml](docker-compose.example.yml).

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
| `SBER_MOCK_LOG_FORMAT` | `pretty` | `pretty` or `json` (always masks passwords, CVC, and PANs) |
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
