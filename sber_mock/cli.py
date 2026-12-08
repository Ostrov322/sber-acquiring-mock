"""CLI entrypoint for launching sber-acquiring-mock."""

from __future__ import annotations

import argparse
from pathlib import Path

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
    parser.add_argument("--data-dir", default=None, help="Directory for append-only events.jsonl")
    parser.add_argument(
        "--ephemeral",
        action="store_true",
        default=None,
        help="Run with in-memory event store only (ideal for CI)",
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
        if "SBER_MOCK_PUBLIC_BASE_URL" not in __import__("os").environ:
            settings.public_base_url = f"http://{settings.host}:{settings.port}"
    if args.data_dir is not None:
        settings.data_dir = Path(args.data_dir)
    if args.ephemeral:
        settings.ephemeral = True

    app = create_app(settings)
    uvicorn.run(app, host=settings.host, port=settings.port, log_config=None)
