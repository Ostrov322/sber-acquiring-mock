"""Runtime configuration and merchant credential loading."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
from typing import Literal, Mapping

CallbackFormat = Literal["json", "json_checksum", "legacy_hmac"]
LogFormat = Literal["pretty", "json"]


@dataclass(frozen=True)
class MerchantCredential:
    username: str
    password: str
    terminal_id: str = "20000001"
    callback_url: str | None = None
    callback_secret: str | None = None


@dataclass
class Settings:
    host: str = "127.0.0.1"
    port: int = 8080
    public_base_url: str = "http://127.0.0.1:8080"
    data_dir: Path = field(default_factory=lambda: Path("data"))
    ephemeral: bool = False
    strict_null: bool = True
    merchants: dict[str, MerchantCredential] = field(default_factory=dict)
    callback_url: str | None = None
    callback_secret: str = "test-callback-secret"
    callback_format: CallbackFormat = "json"
    callback_retries: int = 3
    callback_retry_delay: float = 0.5
    log_format: LogFormat = "pretty"
    log_level: str = "INFO"
    ttl_orders_secs: int = 86400
    ttl_bindings_secs: int = 2592000
    ttl_tmp_secs: int = 300
    outbox_attempt_timeout_secs: float = 10.0
    allowed_callback_hosts: tuple[str, ...] = ()
    control_api_enabled: bool = True
    control_api_token: str | None = None


def _default_merchants() -> dict[str, MerchantCredential]:
    return {
        "test_merchant": MerchantCredential(
            username="test_merchant",
            password="test_password",
            terminal_id="20000001",
        )
    }


def parse_merchants(raw: str | None) -> dict[str, MerchantCredential]:
    if not raw or not raw.strip():
        return _default_merchants()

    text = raw.strip()
    merchants: dict[str, MerchantCredential] = {}

    if text.startswith("{") or text.startswith("["):
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            for idx, (username, value) in enumerate(parsed.items(), 1):
                if isinstance(value, str):
                    merchants[username] = MerchantCredential(
                        username=username,
                        password=value,
                        terminal_id=f"200000{idx:02d}",
                    )
                elif isinstance(value, dict):
                    merchants[username] = MerchantCredential(
                        username=username,
                        password=str(value["password"]),
                        terminal_id=str(value.get("terminal_id", f"200000{idx:02d}")),
                        callback_url=value.get("callback_url") or None,
                        callback_secret=value.get("callback_secret") or None,
                    )
                else:
                    raise ValueError(f"Unsupported merchant entry for '{username}'")
        elif isinstance(parsed, list):
            for idx, item in enumerate(parsed, 1):
                username = str(item["username"])
                merchants[username] = MerchantCredential(
                    username=username,
                    password=str(item["password"]),
                    terminal_id=str(item.get("terminal_id", f"200000{idx:02d}")),
                    callback_url=item.get("callback_url") or None,
                    callback_secret=item.get("callback_secret") or None,
                )
        else:
            raise ValueError("SBER_MOCK_MERCHANTS JSON must be an object or array")
        return merchants or _default_merchants()

    for idx, pair in enumerate(text.split(","), 1):
        pair = pair.strip()
        if not pair:
            continue
        if ":" not in pair:
            raise ValueError(f"Invalid merchant credential '{pair}', expected user:password")
        username, password = pair.split(":", 1)
        username = username.strip()
        if not username or not password:
            raise ValueError(f"Invalid merchant credential '{pair}'")
        merchants[username] = MerchantCredential(
            username=username,
            password=password,
            terminal_id=f"200000{idx:02d}",
        )

    return merchants or _default_merchants()


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    source = os.environ if env is None else env
    host = (source.get("SBER_MOCK_HOST") or "127.0.0.1").strip()
    port = int(source.get("SBER_MOCK_PORT") or "8080")
    default_public_host = "127.0.0.1" if host in ("0.0.0.0", "::", "") else host
    public_base_url = (
        source.get("SBER_MOCK_PUBLIC_BASE_URL") or f"http://{default_public_host}:{port}"
    ).rstrip("/")

    callback_format = (source.get("SBER_MOCK_CALLBACK_FORMAT") or "json").strip()
    if callback_format not in ("json", "json_checksum", "legacy_hmac"):
        raise ValueError(f"Unsupported SBER_MOCK_CALLBACK_FORMAT: {callback_format}")

    log_format = (source.get("SBER_MOCK_LOG_FORMAT") or "pretty").strip()
    if log_format not in ("pretty", "json"):
        raise ValueError(f"Unsupported SBER_MOCK_LOG_FORMAT: {log_format}")

    raw_hosts = source.get("SBER_MOCK_ALLOWED_CALLBACK_HOSTS") or ""
    allowed_hosts = tuple(
        item.strip().lower() for item in raw_hosts.split(",") if item.strip()
    )

    return Settings(
        host=host,
        port=port,
        public_base_url=public_base_url,
        data_dir=Path(source.get("SBER_MOCK_DATA_DIR") or "data"),
        ephemeral=_parse_bool(source.get("SBER_MOCK_EPHEMERAL"), False),
        strict_null=_parse_bool(source.get("SBER_MOCK_STRICT_NULL"), True),
        merchants=parse_merchants(source.get("SBER_MOCK_MERCHANTS")),
        callback_url=(source.get("SBER_MOCK_CALLBACK_URL") or "").strip() or None,
        callback_secret=source.get("SBER_MOCK_CALLBACK_SECRET") or "test-callback-secret",
        callback_format=callback_format,  # type: ignore[arg-type]
        callback_retries=max(1, int(source.get("SBER_MOCK_CALLBACK_RETRIES") or "3")),
        callback_retry_delay=max(0.0, float(source.get("SBER_MOCK_CALLBACK_RETRY_DELAY") or "0.5")),
        log_format=log_format,  # type: ignore[arg-type]
        log_level=(source.get("SBER_MOCK_LOG_LEVEL") or "INFO").strip().upper(),
        ttl_orders_secs=max(0, int(source.get("SBER_MOCK_TTL_ORDERS_SECS") or "86400")),
        ttl_bindings_secs=max(0, int(source.get("SBER_MOCK_TTL_BINDINGS_SECS") or "2592000")),
        ttl_tmp_secs=max(1, int(source.get("SBER_MOCK_TTL_TMP_SECS") or "300")),
        outbox_attempt_timeout_secs=max(
            0.1, float(source.get("SBER_MOCK_OUTBOX_ATTEMPT_TIMEOUT_SECS") or "10.0")
        ),
        allowed_callback_hosts=allowed_hosts,
        control_api_enabled=_parse_bool(source.get("SBER_MOCK_CONTROL_API_ENABLED"), True),
        control_api_token=(source.get("SBER_MOCK_CONTROL_TOKEN") or "").strip() or None,
    )
