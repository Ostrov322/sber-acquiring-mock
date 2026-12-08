"""Immutable per-entity fact storage and transactional file outbox primitives."""

from __future__ import annotations

import atexit
from datetime import datetime, timezone
import errno
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
from typing import Any, Callable
import uuid

from .logging_setup import log_event

logger = logging.getLogger("sber_mock.facts")

# Target <= 700 B for NTFS MFT residency; warn cleanly at >= 1000 B.
HOT_FACT_WARN_BYTES = 1000
MAX_FACT_FILENAME_LEN = 40

_LOWER_ASCII_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_LOWER_FILENAME_RE = re.compile(r"^[a-z0-9_.-]+$")
_POSITIVE_INT_RE = re.compile(r"^[1-9][0-9]*$")

SINGLE_FACTS = frozenset({"order", "meta", "acs", "confirmed"})
NUMBERED_FACTS = frozenset({"txn"})
EVENT_KINDS = frozenset({"binding", "status"})
INDEX_KINDS = frozenset({"order_number", "idempotency", "binding", "binding_state", "delivery"})
STREAM_KINDS = frozenset({"register"})
OUTBOX_EXACT_NAMES = frozenset(
    {
        "cb_created",
        "cb_approved",
        "cb_deposited",
        "cb_reversed",
        "cb_declined",
        "cb_expired",
    }
)
OUTBOX_INDEXED_PREFIXES = ("cb_refund_", "cb_resend_")

_PERMISSION_RETRY_DELAYS_S = (0.001, 0.002, 0.004, 0.008, 0.016)
_UNSUPPORTED_ATOMIC_ERRNOS = frozenset(
    err
    for err in (
        getattr(errno, "EPERM", None),
        getattr(errno, "EOPNOTSUPP", None),
        getattr(errno, "ENOSYS", None),
        getattr(errno, "EXDEV", None),
        getattr(errno, "EINVAL", None),
    )
    if err is not None
)


def hash_key(key: str) -> str:
    """Hash a raw UTF-8 key deterministically without case folding or whitespace trimming."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def make_order_number_key(merchant: str, order_number: str) -> str:
    """Build canonical case-sensitive key for (merchant, orderNumber) index lookups."""
    return json.dumps([merchant, order_number], ensure_ascii=False, separators=(",", ":"))


def make_idempotency_key(merchant: str, endpoint: str, idempotency_key: str) -> str:
    """Build canonical case-sensitive key for idempotency index lookups."""
    return json.dumps(
        [merchant, endpoint, idempotency_key],
        ensure_ascii=False,
        separators=(",", ":"),
    )


def utc_iso_ms(ts_ms: int | None = None) -> str:
    """Format timestamp in UTC ISO 8601 with millisecond precision."""
    ms = int(time.time() * 1000) if ts_ms is None else int(ts_ms)
    sec, rem_ms = divmod(ms, 1000)
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{rem_ms:03d}Z"


def utc_compact_us(ts_ms: int | None = None) -> str:
    """Format sortable UTC timestamp for outbox pointer and stream filenames."""
    if ts_ms is None:
        dt = datetime.now(timezone.utc)
        return f"{dt:%Y%m%dT%H%M%S}{dt.microsecond:06d}Z"
    sec, rem_ms = divmod(int(ts_ms), 1000)
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return f"{dt:%Y%m%dT%H%M%S}{rem_ms * 1000:06d}Z"


def make_envelope(
    key: str,
    fields: dict[str, Any],
    *,
    ts_ms: int | None = None,
) -> dict[str, Any]:
    """Wrap fact fields with standard versioned metadata, omitting None values."""
    out: dict[str, Any] = {
        "v": 1,
        "ts": utc_iso_ms(ts_ms),
        "pid": os.getpid(),
        "key": key,
    }
    for k, v in fields.items():
        if v is not None:
            out[k] = v
    return out


def validate_outbox_name(name: str) -> None:
    if not _LOWER_ASCII_NAME_RE.fullmatch(name):
        raise ValueError(f"Invalid outbox name: {name!r}")
    if name in OUTBOX_EXACT_NAMES:
        return
    for prefix in OUTBOX_INDEXED_PREFIXES:
        if name.startswith(prefix):
            suffix = name[len(prefix) :]
            if _POSITIVE_INT_RE.fullmatch(suffix):
                return
    raise ValueError(f"Unregistered outbox name: {name!r}")


def validate_index_kind(kind: str) -> None:
    if kind not in INDEX_KINDS:
        raise ValueError(f"Unregistered index kind: {kind!r}")


def validate_stream_kind(kind: str) -> None:
    if kind not in STREAM_KINDS:
        raise ValueError(f"Unregistered stream kind: {kind!r}")


def validate_order_stem(stem: str) -> None:
    """Validate fact or outbox filename stem against strict registry rules."""
    if not stem or not _LOWER_FILENAME_RE.fullmatch(stem):
        raise ValueError(f"Invalid fact stem characters (must be lowercase ASCII): {stem!r}")
    filename = f"{stem}.json"
    if len(filename) > MAX_FACT_FILENAME_LEN:
        raise ValueError(
            f"Fact filename {filename!r} exceeds {MAX_FACT_FILENAME_LEN} chars ({len(filename)})"
        )

    if stem in SINGLE_FACTS:
        return

    if stem.startswith("outbox_"):
        rest = stem[len("outbox_") :]
        if "." not in rest:
            validate_outbox_name(rest)
            return
        name, sub = rest.split(".", 1)
        validate_outbox_name(name)
        if sub in ("done", "stop"):
            return
        if sub.startswith("try-") and _POSITIVE_INT_RE.fullmatch(sub[4:]):
            return
        raise ValueError(f"Unregistered outbox subfact: {stem!r}")

    if stem.startswith("event_"):
        body = stem[len("event_") :]
        if "-" in body:
            kind, num = body.split("-", 1)
            if kind in EVENT_KINDS and _POSITIVE_INT_RE.fullmatch(num):
                return
        raise ValueError(f"Unregistered event fact: {stem!r}")

    if "-" in stem:
        prefix, num = stem.split("-", 1)
        if prefix in NUMBERED_FACTS and _POSITIVE_INT_RE.fullmatch(num):
            return

    raise ValueError(f"Unregistered fact name: {stem!r}")


def _encode_compact_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class FactStore:
    """Stateless, lock-free immutable fact store backed by atomic filesystem primitives."""

    def __init__(
        self,
        data_dir: Path | None = None,
        *,
        ephemeral: bool = False,
        namespace: str = "sber",
        verify_capabilities: bool = True,
    ) -> None:
        if not _LOWER_ASCII_NAME_RE.fullmatch(namespace):
            raise ValueError(f"Invalid namespace: {namespace!r}")

        self.ephemeral = ephemeral or data_dir is None
        self.namespace = namespace
        self._temp_dir_obj: tempfile.TemporaryDirectory[str] | None = None

        if self.ephemeral:
            self._temp_dir_obj = tempfile.TemporaryDirectory(prefix="sber-mock-")
            self.root = Path(self._temp_dir_obj.name)
            atexit.register(self.close)
        else:
            self.root = Path(data_dir)  # type: ignore[arg-type]

        self.base = self.root / namespace
        self.orders_dir = self.base / "orders"
        self.index_dir = self.base / "index"
        self.stream_dir = self.base / "stream"
        self.outbox_dir = self.base / "_outbox"
        self._last_cleanup_monotonic = 0.0

        self._ensure_layout()
        if verify_capabilities:
            self._verify_atomic_create_once()

    def _ensure_layout(self) -> None:
        self.orders_dir.mkdir(parents=True, exist_ok=True)
        self.index_dir.mkdir(parents=True, exist_ok=True)
        self.stream_dir.mkdir(parents=True, exist_ok=True)
        self.outbox_dir.mkdir(parents=True, exist_ok=True)

    def _verify_atomic_create_once(self) -> None:
        """Fail loudly at startup if the underlying filesystem lacks atomic no-replace."""
        probe_name = f".probe.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        probe_path = self.base / probe_name
        try:
            first = self._publish_bytes_once(self.base, probe_name, b"{}", temp_prefix="probe")
            second = self._publish_bytes_once(self.base, probe_name, b"{}", temp_prefix="probe")
            if not first or second:
                raise RuntimeError(
                    f"Filesystem at {self.root} failed atomic create-once check "
                    f"(first={first}, second={second})"
                )
        except OSError as exc:
            if not isinstance(exc, PermissionError) and exc.errno in _UNSUPPORTED_ATOMIC_ERRNOS:
                raise RuntimeError(
                    f"Filesystem at {self.root} does not support atomic create-once "
                    f"publication: {exc}"
                ) from exc
            raise
        finally:
            self._unlink_quiet(probe_path)

    def close(self) -> None:
        if self._temp_dir_obj is not None:
            try:
                self._temp_dir_obj.cleanup()
            except Exception:
                pass
            self._temp_dir_obj = None

    # ------------------------------------------------------------------
    # Low-level atomic file I/O
    # ------------------------------------------------------------------
    @staticmethod
    def _retry_permission(fn: Callable[[], Any], path: Path) -> Any:
        """Retry transient PermissionError (e.g., AV/indexer handle) with exponential backoff."""
        pid = os.getpid()
        for idx, delay in enumerate(_PERMISSION_RETRY_DELAYS_S):
            try:
                return fn()
            except PermissionError:
                log_event(
                    logger,
                    logging.WARNING,
                    "facts.permission_retry",
                    pid=pid,
                    attempt=idx + 1,
                    delay_ms=int(delay * 1000),
                    path=str(path),
                )
                time.sleep(delay)
        return fn()

    @staticmethod
    def _unlink_quiet(path: Path) -> None:
        try:
            FactStore._retry_permission(lambda: os.unlink(str(path)), path)
        except OSError:
            pass

    @staticmethod
    def _write_raw_excl(path: Path, raw: bytes) -> None:
        fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            view = memoryview(raw)
            offset = 0
            while offset < len(raw):
                offset += os.write(fd, view[offset:])
        finally:
            os.close(fd)

    def _write_temp_excl(self, directory: Path, temp_prefix: str, raw: bytes) -> Path:
        """Create and populate a fresh temp file, retrying transient PermissionError cleanly."""
        pid = os.getpid()
        prefix = temp_prefix[:10]
        for idx, delay in enumerate(_PERMISSION_RETRY_DELAYS_S):
            tmp = directory / f".{prefix}.{pid}.{uuid.uuid4().hex[:12]}.tmp"
            try:
                self._write_raw_excl(tmp, raw)
                return tmp
            except PermissionError:
                self._unlink_quiet(tmp)
                log_event(
                    logger,
                    logging.WARNING,
                    "facts.permission_retry",
                    pid=pid,
                    attempt=idx + 1,
                    delay_ms=int(delay * 1000),
                    path=str(tmp),
                )
                time.sleep(delay)
            except BaseException:
                self._unlink_quiet(tmp)
                raise

        tmp = directory / f".{prefix}.{pid}.{uuid.uuid4().hex[:12]}.tmp"
        try:
            self._write_raw_excl(tmp, raw)
            return tmp
        except BaseException:
            self._unlink_quiet(tmp)
            raise

    def _publish_bytes_once(
        self,
        directory: Path,
        filename: str,
        raw: bytes,
        *,
        temp_prefix: str,
    ) -> bool:
        """Publish bytes atomically under target filename; return False if target exists."""
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / filename
        tmp = self._write_temp_excl(directory, temp_prefix, raw)

        try:
            if os.name == "nt":
                # Windows os.rename fails atomically with FileExistsError and preserves MFT residency.
                self._retry_permission(lambda: os.rename(str(tmp), str(target)), target)
                return True

            # POSIX os.rename overwrites silently; os.link is strictly atomic and raises EEXIST.
            self._retry_permission(lambda: os.link(str(tmp), str(target)), target)
            return True
        except FileExistsError:
            return False
        except OSError as exc:
            if not isinstance(exc, PermissionError) and exc.errno in _UNSUPPORTED_ATOMIC_ERRNOS:
                raise RuntimeError(
                    f"Filesystem at {directory} does not support atomic create-once "
                    f"publication: {exc}"
                ) from exc
            raise
        finally:
            self._unlink_quiet(tmp)

    def put_once(
        self,
        directory: Path,
        stem: str,
        fact: dict[str, Any],
        *,
        validate_stem: bool = True,
        warn_size: bool = True,
    ) -> tuple[bool, dict[str, Any]]:
        """Create a fact JSON file once. Returns (created_by_us, actual_fact)."""
        if validate_stem:
            validate_order_stem(stem)
        elif not stem or not _LOWER_FILENAME_RE.fullmatch(stem):
            raise ValueError(f"Invalid stem: {stem!r}")

        raw = _encode_compact_json(fact)
        if warn_size and len(raw) >= HOT_FACT_WARN_BYTES:
            log_event(
                logger,
                logging.WARNING,
                "facts.hot_fact_oversize",
                stem=stem,
                bytes=len(raw),
                threshold=HOT_FACT_WARN_BYTES,
            )

        temp_prefix = stem if len(stem) <= 10 else stem[:10]
        created = self._publish_bytes_once(
            directory,
            f"{stem}.json",
            raw,
            temp_prefix=temp_prefix,
        )
        if created:
            return True, fact

        existing = self.get(directory, stem)
        if existing is None:
            raise FileNotFoundError(
                f"Fact collided on create but could not be read: {directory / (stem + '.json')}"
            )
        return False, existing

    def get(self, directory: Path, stem: str) -> dict[str, Any] | None:
        """Read a JSON fact file; return None if absent, propagate corruption/IO errors."""
        path = directory / f"{stem}.json"

        def _read() -> dict[str, Any]:
            with open(path, "r", encoding="utf-8") as handle:
                return json.load(handle)

        try:
            return self._retry_permission(_read, path)
        except FileNotFoundError:
            return None

    # ------------------------------------------------------------------
    # Directory locators
    # ------------------------------------------------------------------
    def order_dir(self, order_id: str) -> Path:
        return self.orders_dir / hash_key(order_id)

    def order_dir_by_hash(self, order_hash: str) -> Path:
        return self.orders_dir / order_hash

    def binding_state_dir(self, binding_id: str) -> Path:
        return self.index_dir / "binding_state" / hash_key(binding_id)

    # ------------------------------------------------------------------
    # Order & numbered facts
    # ------------------------------------------------------------------
    def put_order_fact(
        self,
        order_id: str,
        fact_name: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        if fact_name not in SINGLE_FACTS:
            raise ValueError(f"Unregistered single order fact: {fact_name!r}")
        fact = make_envelope(order_id, fields, ts_ms=ts_ms)
        return self.put_once(
            self.order_dir(order_id),
            fact_name,
            fact,
            warn_size=(fact_name != "meta"),
        )

    def get_order_fact(self, order_id: str, fact_name: str) -> dict[str, Any] | None:
        if fact_name not in SINGLE_FACTS:
            raise ValueError(f"Unregistered single order fact: {fact_name!r}")
        return self.get(self.order_dir(order_id), fact_name)

    def put_numbered_fact_at(
        self,
        directory: Path,
        prefix: str,
        n: int,
        key: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        if n < 1:
            raise ValueError(f"Numbered fact index must be >= 1, got {n}")
        stem = f"{prefix}-{n}"
        validate_order_stem(stem)
        fact = make_envelope(key, fields, ts_ms=ts_ms)
        return self.put_once(directory, stem, fact)

    def append_numbered_fact(
        self,
        directory: Path,
        prefix: str,
        key: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[int, dict[str, Any]]:
        validate_order_stem(f"{prefix}-1")
        directory.mkdir(parents=True, exist_ok=True)
        existing_max = 0
        try:
            for name in os.listdir(directory):
                if name.startswith(".") or name.startswith("_"):
                    continue
                if name.startswith(prefix + "-") and name.endswith(".json"):
                    num_part = name[len(prefix) + 1 : -5]
                    if _POSITIVE_INT_RE.fullmatch(num_part):
                        existing_max = max(existing_max, int(num_part))
        except FileNotFoundError:
            existing_max = 0

        n = existing_max + 1
        while True:
            fact = make_envelope(key, fields, ts_ms=ts_ms)
            created, saved = self.put_once(directory, f"{prefix}-{n}", fact)
            if created:
                return n, saved
            n += 1

    def list_numbered(self, directory: Path, prefix: str) -> list[tuple[int, dict[str, Any]]]:
        validate_order_stem(f"{prefix}-1")
        if not directory.exists():
            return []
        nums: list[int] = []
        for entry in os.scandir(directory):
            name = entry.name
            if name.startswith(".") or name.startswith("_"):
                continue
            if not entry.is_file():
                continue
            if name.startswith(prefix + "-") and name.endswith(".json"):
                num_part = name[len(prefix) + 1 : -5]
                if _POSITIVE_INT_RE.fullmatch(num_part):
                    nums.append(int(num_part))
        nums.sort()
        items: list[tuple[int, dict[str, Any]]] = []
        for n in nums:
            data = self.get(directory, f"{prefix}-{n}")
            if data is not None:
                items.append((n, data))
        return items

    def list_order_dirs(self) -> list[Path]:
        if not self.orders_dir.exists():
            return []
        result: list[Path] = []
        for entry in os.scandir(self.orders_dir):
            if entry.name.startswith(".") or entry.name.startswith("_"):
                continue
            if entry.is_dir():
                result.append(Path(entry.path))
        result.sort(key=lambda p: p.name)
        return result

    # ------------------------------------------------------------------
    # Secondary indexes & global streams
    # ------------------------------------------------------------------
    def put_index_once(
        self,
        kind: str,
        key: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        validate_index_kind(kind)
        kind_dir = self.index_dir / kind
        fact = make_envelope(key, fields, ts_ms=ts_ms)
        return self.put_once(
            kind_dir,
            hash_key(key),
            fact,
            validate_stem=False,
        )

    def get_index(self, kind: str, key: str) -> dict[str, Any] | None:
        validate_index_kind(kind)
        return self.get(self.index_dir / kind, hash_key(key))

    def remove_index(self, kind: str, key: str) -> None:
        validate_index_kind(kind)
        self._unlink_quiet(self.index_dir / kind / f"{hash_key(key)}.json")

    def list_index_items(self, kind: str) -> list[dict[str, Any]]:
        validate_index_kind(kind)
        kind_dir = self.index_dir / kind
        if not kind_dir.exists():
            return []
        items: list[dict[str, Any]] = []
        for entry in os.scandir(kind_dir):
            if entry.name.startswith(".") or entry.name.startswith("_"):
                continue
            if entry.is_file() and entry.name.endswith(".json"):
                data = self.get(kind_dir, entry.name[:-5])
                if data is not None:
                    items.append(data)
        return items

    def append_stream(
        self,
        kind: str,
        key: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> dict[str, Any]:
        validate_stream_kind(kind)
        kind_dir = self.stream_dir / kind
        fact = make_envelope(key, fields, ts_ms=ts_ms)
        stem = f"{utc_compact_us(ts_ms).lower()}-{os.getpid()}-{uuid.uuid4().hex}"
        _, saved = self.put_once(kind_dir, stem, fact, validate_stem=False)
        return saved

    def list_stream(self, kind: str) -> list[dict[str, Any]]:
        validate_stream_kind(kind)
        kind_dir = self.stream_dir / kind
        if not kind_dir.exists():
            return []
        stems: list[str] = []
        for entry in os.scandir(kind_dir):
            if entry.name.startswith(".") or entry.name.startswith("_"):
                continue
            if entry.is_file() and entry.name.endswith(".json"):
                stems.append(entry.name[:-5])
        stems.sort()
        items: list[dict[str, Any]] = []
        for stem in stems:
            data = self.get(kind_dir, stem)
            if data is not None:
                items.append(data)
        return items

    # ------------------------------------------------------------------
    # Ephemeral index/service pointers (_processing.ptr & _outbox/*.ptr)
    # ------------------------------------------------------------------
    def mark_processing(self, order_id: str, ts_ms: int) -> None:
        order_hash = hash_key(order_id)
        payload = make_envelope(
            order_id,
            {"order_hash": order_hash, "ts_ms": ts_ms},
            ts_ms=ts_ms,
        )
        self._publish_bytes_once(
            self.order_dir_by_hash(order_hash),
            "_processing.ptr",
            _encode_compact_json(payload),
            temp_prefix="proc",
        )

    def clear_processing(self, order_id: str) -> None:
        self._unlink_quiet(self.order_dir(order_id) / "_processing.ptr")

    def outbox_ptr_filename(self, order_hash: str, name: str, due_at_ms: int) -> str:
        validate_outbox_name(name)
        due_compact = utc_compact_us(due_at_ms).lower()
        return f"{due_compact}-{order_hash}-{name}.ptr"

    def ensure_outbox_ptr(
        self,
        order_id: str,
        order_hash: str,
        name: str,
        due_at_ms: int,
    ) -> Path:
        filename = self.outbox_ptr_filename(order_hash, name, due_at_ms)
        payload = make_envelope(
            order_id,
            {"order_hash": order_hash, "name": name, "due_at_ms": due_at_ms},
            ts_ms=due_at_ms,
        )
        self._publish_bytes_once(
            self.outbox_dir,
            filename,
            _encode_compact_json(payload),
            temp_prefix=name,
        )
        return self.outbox_dir / filename

    def remove_outbox_ptr(self, order_hash: str, name: str) -> None:
        validate_outbox_name(name)
        if not self.outbox_dir.exists():
            return
        suffix = f"-{order_hash}-{name}.ptr"
        for entry in os.scandir(self.outbox_dir):
            if entry.name.endswith(suffix) and entry.is_file():
                self._unlink_quiet(Path(entry.path))

    # ------------------------------------------------------------------
    # Transactional outbox primitives
    # ------------------------------------------------------------------
    def create_outbox_intent(
        self,
        order_id: str,
        name: str,
        fields: dict[str, Any],
        *,
        due_at_ms: int,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        validate_outbox_name(name)
        order_hash = hash_key(order_id)
        intent_fields = dict(fields)
        intent_fields["due_at_ms"] = due_at_ms
        fact = make_envelope(order_id, intent_fields, ts_ms=ts_ms)
        created, actual = self.put_once(
            self.order_dir_by_hash(order_hash),
            f"outbox_{name}",
            fact,
        )
        self.ensure_outbox_ptr(order_id, order_hash, name, int(actual["due_at_ms"]))
        return created, actual

    def claim_outbox_try(
        self,
        order_id: str,
        name: str,
        try_n: int,
        started_at_ms: int,
    ) -> tuple[bool, dict[str, Any]]:
        validate_outbox_name(name)
        if try_n < 1:
            raise ValueError(f"try_n must be >= 1, got {try_n}")
        fact = make_envelope(
            order_id,
            {"try_n": try_n, "started_at_ms": started_at_ms},
            ts_ms=started_at_ms,
        )
        return self.put_once(self.order_dir(order_id), f"outbox_{name}.try-{try_n}", fact)

    def mark_outbox_done(
        self,
        order_id: str,
        name: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        validate_outbox_name(name)
        fact = make_envelope(order_id, fields, ts_ms=ts_ms)
        created, actual = self.put_once(
            self.order_dir(order_id),
            f"outbox_{name}.done",
            fact,
        )
        self.remove_outbox_ptr(hash_key(order_id), name)
        return created, actual

    def mark_outbox_stop(
        self,
        order_id: str,
        name: str,
        fields: dict[str, Any],
        *,
        ts_ms: int | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        validate_outbox_name(name)
        fact = make_envelope(order_id, fields, ts_ms=ts_ms)
        created, actual = self.put_once(
            self.order_dir(order_id),
            f"outbox_{name}.stop",
            fact,
        )
        self.remove_outbox_ptr(hash_key(order_id), name)
        return created, actual

    def read_outbox_state(self, order_dir: Path, name: str) -> dict[str, Any] | None:
        validate_outbox_name(name)
        base_stem = f"outbox_{name}"
        intent = self.get(order_dir, base_stem)
        if intent is None:
            return None

        try_nums: list[int] = []
        try_prefix = f"{base_stem}.try-"
        for entry in os.scandir(order_dir):
            fname = entry.name
            if fname.startswith(".") or not entry.is_file():
                continue
            if fname.startswith(try_prefix) and fname.endswith(".json"):
                num_str = fname[len(try_prefix) : -5]
                if _POSITIVE_INT_RE.fullmatch(num_str):
                    try_nums.append(int(num_str))
        try_nums.sort()

        tries: list[tuple[int, dict[str, Any]]] = []
        for n in try_nums:
            item = self.get(order_dir, f"{base_stem}.try-{n}")
            if item is not None:
                tries.append((n, item))

        done = self.get(order_dir, f"{base_stem}.done")
        stop = self.get(order_dir, f"{base_stem}.stop")
        return {"intent": intent, "tries": tries, "done": done, "stop": stop}

    def list_outbox_names_in_dir(self, order_dir: Path) -> list[str]:
        if not order_dir.exists():
            return []
        names: list[str] = []
        for entry in os.scandir(order_dir):
            fname = entry.name
            if fname.startswith(".") or not entry.is_file():
                continue
            if fname.startswith("outbox_") and fname.endswith(".json"):
                stem = fname[:-5]
                rest = stem[len("outbox_") :]
                if "." not in rest:
                    names.append(rest)
        names.sort()
        return names

    def list_outbox_ptrs(self) -> list[tuple[Path, dict[str, Any]]]:
        if not self.outbox_dir.exists():
            return []
        entries: list[tuple[str, Path]] = []
        for entry in os.scandir(self.outbox_dir):
            if entry.name.startswith(".") or not entry.name.endswith(".ptr"):
                continue
            if entry.is_file():
                entries.append((entry.name, Path(entry.path)))
        entries.sort(key=lambda item: item[0])

        result: list[tuple[Path, dict[str, Any]]] = []
        for fname, path in entries:
            def _read_ptr() -> dict[str, Any]:
                with open(path, "r", encoding="utf-8") as handle:
                    return json.load(handle)

            try:
                data = self._retry_permission(_read_ptr, path)
                result.append((path, data))
            except FileNotFoundError:
                continue
            except PermissionError:
                # Transient sharing violation even after retries; skip this pointer for now.
                log_event(
                    logger,
                    logging.WARNING,
                    "facts.ptr_read_skipped",
                    pid=os.getpid(),
                    path=str(path),
                )
                continue
            except json.JSONDecodeError:
                parts = fname[:-4].split("-", 2)
                if len(parts) == 3:
                    result.append((path, {"order_hash": parts[1], "name": parts[2], "due_at_ms": 0}))
        return result

    # ------------------------------------------------------------------
    # TTL cleanup & reset
    # ------------------------------------------------------------------
    @staticmethod
    def _clean_tmp_in_dir(directory: Path, cutoff_epoch_s: float) -> int:
        if not directory.exists():
            return 0
        removed = 0
        try:
            for entry in os.scandir(directory):
                if entry.name.startswith(".") and entry.name.endswith(".tmp") and entry.is_file():
                    try:
                        if entry.stat().st_mtime <= cutoff_epoch_s:
                            os.unlink(entry.path)
                            removed += 1
                    except OSError:
                        pass
        except FileNotFoundError:
            pass
        return removed

    @staticmethod
    def _dir_latest_mtime(directory: Path) -> float:
        latest = directory.stat().st_mtime
        try:
            for entry in os.scandir(directory):
                try:
                    latest = max(latest, entry.stat().st_mtime)
                except OSError:
                    pass
        except FileNotFoundError:
            pass
        return latest

    def _retire_order_dir(self, odir: Path, order_hash: str) -> None:
        """Delete an expired order directory along with all dependent order indexes."""
        order_fact = self.get(odir, "order")
        if order_fact:
            merchant = str(order_fact.get("merchant") or "")
            order_number = str(order_fact.get("order_number") or "")
            if merchant and order_number:
                self.remove_index("order_number", make_order_number_key(merchant, order_number))
            if order_fact.get("idem_key") and merchant:
                ep = "registerPreAuth" if order_fact.get("two_stage") else "register"
                self.remove_index(
                    "idempotency",
                    make_idempotency_key(merchant, ep, str(order_fact["idem_key"])),
                )
            if order_fact.get("cb_delivery_id"):
                self.remove_index("delivery", str(order_fact["cb_delivery_id"]))

            confirmed_fact = self.get(odir, "confirmed")
            if confirmed_fact:
                if confirmed_fact.get("cb_delivery_id"):
                    self.remove_index("delivery", str(confirmed_fact["cb_delivery_id"]))
                if confirmed_fact.get("idem_key") and merchant:
                    c_ep = "paymentOrderBinding" if confirmed_fact.get("used_binding") else "decline"
                    self.remove_index(
                        "idempotency",
                        make_idempotency_key(merchant, c_ep, str(confirmed_fact["idem_key"])),
                    )

            for _, tf in self.list_numbered(odir, "txn"):
                if tf.get("cb_delivery_id"):
                    self.remove_index("delivery", str(tf["cb_delivery_id"]))
                if tf.get("idem_key") and merchant and tf.get("op"):
                    self.remove_index(
                        "idempotency",
                        make_idempotency_key(merchant, str(tf["op"]), str(tf["idem_key"])),
                    )

        for name in self.list_outbox_names_in_dir(odir):
            intent = self.get(odir, f"outbox_{name}")
            if intent and intent.get("delivery_id"):
                self.remove_index("delivery", str(intent["delivery_id"]))

        self._remove_order_ptrs(order_hash)
        shutil.rmtree(odir, ignore_errors=True)

    def _prune_orphan_order_indexes(self, directory: Path, cutoff_epoch_s: float) -> int:
        """Remove old index entries only when their owning order directory no longer exists."""
        if not directory.exists():
            return 0
        removed = 0
        for entry in os.scandir(directory):
            if entry.name.startswith(".") or not entry.is_file() or not entry.name.endswith(".json"):
                continue
            try:
                if entry.stat().st_mtime >= cutoff_epoch_s:
                    continue
                data = self.get(directory, entry.name[:-5])
                order_id = data.get("order_id") if isinstance(data, dict) else None
                if isinstance(order_id, str) and order_id:
                    if (self.order_dir(order_id) / "order.json").exists():
                        continue
                os.unlink(entry.path)
                removed += 1
            except OSError:
                pass
        return removed

    def cleanup_ttl(
        self,
        *,
        ttl_orders_secs: int = 86400,
        ttl_bindings_secs: int = 2592000,
        ttl_tmp_secs: int = 300,
        force: bool = False,
    ) -> int:
        """Lazily remove expired temp files, order directories, streams, and orphan indexes."""
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_cleanup_monotonic) < 60.0:
            return 0
        self._last_cleanup_monotonic = now_mono

        now_s = time.time()
        tmp_cutoff = now_s - max(0, ttl_tmp_secs)
        removed = 0

        # 1. Orphan .tmp files in top-level service dirs
        removed += self._clean_tmp_in_dir(self.outbox_dir, tmp_cutoff)
        for kind in INDEX_KINDS:
            removed += self._clean_tmp_in_dir(self.index_dir / kind, tmp_cutoff)
        for kind in STREAM_KINDS:
            removed += self._clean_tmp_in_dir(self.stream_dir / kind, tmp_cutoff)

        # 2. Order directories + nested .tmp cleanup + coupled index retirement
        order_cutoff = now_s - ttl_orders_secs if ttl_orders_secs > 0 else None
        if self.orders_dir.exists():
            for entry in os.scandir(self.orders_dir):
                if entry.name.startswith(".") or entry.name.startswith("_"):
                    continue
                if not entry.is_dir():
                    continue
                odir = Path(entry.path)
                removed += self._clean_tmp_in_dir(odir, tmp_cutoff)
                if order_cutoff is not None:
                    try:
                        if self._dir_latest_mtime(odir) < order_cutoff:
                            self._retire_order_dir(odir, entry.name)
                            removed += 1
                    except OSError:
                        pass

        # 3. Orphan short-lived indexes & streams
        if order_cutoff is not None:
            for kind in ("order_number", "idempotency", "delivery"):
                removed += self._prune_orphan_order_indexes(self.index_dir / kind, order_cutoff)
            for kind in STREAM_KINDS:
                removed += self._prune_files_older_than(self.stream_dir / kind, order_cutoff)

        # 4. Long-lived binding indexes & binding_state directories
        binding_cutoff = now_s - ttl_bindings_secs if ttl_bindings_secs > 0 else None
        if binding_cutoff is not None:
            removed += self._prune_files_older_than(self.index_dir / "binding", binding_cutoff)
            bstate_root = self.index_dir / "binding_state"
            if bstate_root.exists():
                for entry in os.scandir(bstate_root):
                    if entry.is_dir():
                        removed += self._clean_tmp_in_dir(Path(entry.path), tmp_cutoff)
                        try:
                            if self._dir_latest_mtime(Path(entry.path)) < binding_cutoff:
                                shutil.rmtree(entry.path, ignore_errors=True)
                                removed += 1
                        except OSError:
                            pass

        return removed

    def _remove_order_ptrs(self, order_hash: str) -> None:
        if not self.outbox_dir.exists():
            return
        needle = f"-{order_hash}-"
        for entry in os.scandir(self.outbox_dir):
            if needle in entry.name and entry.name.endswith(".ptr") and entry.is_file():
                self._unlink_quiet(Path(entry.path))

    @staticmethod
    def _prune_files_older_than(directory: Path, cutoff_epoch_s: float) -> int:
        if not directory.exists():
            return 0
        removed = 0
        for entry in os.scandir(directory):
            if entry.is_file():
                try:
                    if entry.stat().st_mtime < cutoff_epoch_s:
                        os.unlink(entry.path)
                        removed += 1
                except OSError:
                    pass
        return removed

    def clear(self) -> None:
        """Delete all persisted state across orders, indexes, streams, and outbox."""
        for sub in (self.orders_dir, self.index_dir, self.stream_dir, self.outbox_dir):
            if sub.exists():
                shutil.rmtree(sub, ignore_errors=True)
        self._ensure_layout()
