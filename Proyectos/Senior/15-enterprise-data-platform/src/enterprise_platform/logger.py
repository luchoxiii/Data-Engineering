"""Logging estructurado que respeta LOG_LEVEL sin sobrescribir configuraciones explícitas."""

from __future__ import annotations

import logging
import os
import sys


def _parse_level(level: str | None) -> int:
    raw = (level or os.getenv("LOG_LEVEL", "INFO")).strip().upper()
    return getattr(logging, raw, logging.INFO)


def configure_logging(level: str | None = None) -> None:
    lvl = _parse_level(level)
    root_logger = logging.getLogger("enterprise_platform")
    root_logger.setLevel(lvl)
    if not root_logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(
            logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s", "%Y-%m-%dT%H:%M:%SZ")
        )
        root_logger.addHandler(handler)
    root_logger.propagate = False


def get_logger(name: str) -> logging.Logger:
    root_logger = logging.getLogger("enterprise_platform")
    if not root_logger.handlers:
        configure_logging()
    return logging.getLogger(name)
