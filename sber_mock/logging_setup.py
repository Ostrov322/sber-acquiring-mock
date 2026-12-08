"""Structured logging with automatic credential and PAN masking."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import re
from typing import Any
from urllib.parse import parse_qsl, quote_plus, urlsplit, urlunsplit

SENSITIVE_SECRET_KEYS = frozenset(
    {"password", "cvc", "cvv", "secret", "token", "callback_secret", "api_key"}
)
PAN_KEYS = frozenset({"pan", "cardnumber", "card_number"})
URL_KEYS = frozenset(
    {
        "url",
        "target_url",
        "targeturl",
        "callback_url",
        "callbackurl",
        "dynamic_callback_url",
        "dynamiccallbackurl",
        "return_url",
        "returnurl",
        "fail_url",
        "failurl",
    }
)


def redact_url(raw: str) -> str:
    """Strip userinfo credentials and redact query parameter values from a URL."""
    text = raw.strip()
    if not text:
        return text
    try:
        parts = urlsplit(text)
    except ValueError:
        return "***"
    if not parts.scheme and not parts.netloc:
        return text

    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = host
    if parts.port is not None:
        netloc = f"{netloc}:{parts.port}"
    if parts.username is not None or parts.password is not None:
        netloc = f"***@{netloc}"

    query = parts.query
    if query:
        pairs = parse_qsl(query, keep_blank_values=True)
        query = "&".join(f"{quote_plus(k)}=***" for k, _ in pairs) if pairs else "***"

    fragment = "***" if parts.fragment else ""
    return urlunsplit((parts.scheme, netloc, parts.path, query, fragment))


def mask_pan_value(raw: str) -> str:
    if "*" in raw:
        return raw
    digits = re.sub(r"[\s-]+", "", raw)
    if len(digits) < 10 or not digits.isdigit():
        return "***"
    return f"{digits[:6]}{'*' * (len(digits) - 10)}{digits[-4:]}"


def mask_sensitive(value: Any) -> Any:
    if isinstance(value, dict):
        masked: dict[str, Any] = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if lowered in SENSITIVE_SECRET_KEYS:
                masked[key] = "***"
            elif lowered in PAN_KEYS and isinstance(item, str):
                masked[key] = mask_pan_value(item)
            elif lowered in URL_KEYS and isinstance(item, str):
                masked[key] = redact_url(item)
            else:
                masked[key] = mask_sensitive(item)
        return masked
    if isinstance(value, list):
        return [mask_sensitive(item) for item in value]
    if isinstance(value, tuple):
        return [mask_sensitive(item) for item in value]
    return value


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": getattr(record, "event", record.getMessage()),
        }
        extra_fields = getattr(record, "fields", None)
        if isinstance(extra_fields, dict):
            payload.update(mask_sensitive(extra_fields))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


class PrettyLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        event = getattr(record, "event", record.getMessage())
        extra_fields = getattr(record, "fields", None)
        suffix = ""
        if isinstance(extra_fields, dict) and extra_fields:
            scrubbed = mask_sensitive(extra_fields)
            pairs = [f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in scrubbed.items() if v is not None]
            if pairs:
                suffix = " " + " ".join(pairs)
        line = f"{ts} [{record.levelname}] {event}{suffix}"
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


def configure_logging(level: str = "INFO", fmt: str = "pretty") -> logging.Logger:
    logger = logging.getLogger("sber_mock")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.handlers.clear()

    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter() if fmt == "json" else PrettyLogFormatter())
    logger.addHandler(handler)
    logger.propagate = True
    return logger


def log_event(logger: logging.Logger, level: int, event: str, **fields: Any) -> None:
    scrubbed = mask_sensitive(fields)
    logger.log(level, event, extra={"event": event, "fields": scrubbed})
