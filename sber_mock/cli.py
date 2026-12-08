"""CLI entrypoint for launching sber-acquiring-mock."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import tempfile

import uvicorn

from .app import create_app
from .config import load_settings


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sber-acquiring-mock",
        description="Clean-room local acquiring gateway emulator compatible with Sberbank REST API v1.1.13.",
    )
    parser.add_argument("--host", default=None, help="Bind host (default: SBER_MOCK_HOST or 127.0.0.1)")
    parser.add_argument("--port", type=int, default=None, help="Bind port (default: SBER_MOCK_PORT or 8080)")
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Root directory for immutable per-entity fact storage",
    )
    parser.add_argument(
        "--ephemeral",
        action="store_true",
        default=None,
        help="Use a disposable temporary fact-store directory (ideal for CI)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Number of uvicorn worker processes sharing the fact store (default: 1)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    settings = load_settings()

    if args.host is not None:
        settings.host = args.host
    if args.port is not None:
        settings.port = args.port
    if args.host is not None or args.port is not None:
        if "SBER_MOCK_PUBLIC_BASE_URL" not in os.environ:
            pub_host = "127.0.0.1" if settings.host in ("0.0.0.0", "::", "") else settings.host
            settings.public_base_url = f"http://{pub_host}:{settings.port}"
    if args.data_dir is not None:
        settings.data_dir = Path(args.data_dir)
    if args.ephemeral:
        settings.ephemeral = True

    workers = max(1, int(args.workers))
    if workers == 1:
        app = create_app(settings)
        uvicorn.run(app, host=settings.host, port=settings.port, log_config=None)
        return

    shared_temp_dir: tempfile.TemporaryDirectory[str] | None = None
    try:
        os.environ["SBER_MOCK_HOST"] = settings.host
        os.environ["SBER_MOCK_PORT"] = str(settings.port)
        os.environ["SBER_MOCK_PUBLIC_BASE_URL"] = settings.public_base_url
        if settings.ephemeral:
            shared_temp_dir = tempfile.TemporaryDirectory(prefix="sber-mock-workers-")
            os.environ["SBER_MOCK_DATA_DIR"] = shared_temp_dir.name
            os.environ["SBER_MOCK_EPHEMERAL"] = "false"
        else:
            os.environ["SBER_MOCK_DATA_DIR"] = str(settings.data_dir)
            os.environ["SBER_MOCK_EPHEMERAL"] = "false"

        uvicorn.run(
            "sber_mock.app:create_app",
            factory=True,
            host=settings.host,
            port=settings.port,
            workers=workers,
            log_config=None,
        )
    finally:
        if shared_temp_dir is not None:
            shared_temp_dir.cleanup()
