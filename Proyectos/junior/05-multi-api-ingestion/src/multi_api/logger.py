"""Logging estructurado con redacción de cabeceras sensibles (OWASP A02/A09)."""

from __future__ import annotations

import logging
import os
import sys

ROOT_LOGGER_NAME = "multi_api"
SENSITIVE_HEADERS: frozenset[str] = frozenset(
    {"authorization", "x-api-key", "api-key", "cookie", "set-cookie", "proxy-authorization"}
)


def redact_headers(headers: dict[str, str] | None) -> dict[str, str]:
    """Enmascara credenciales antes de registrar encabezados en logs."""
    if not headers:
        return {}
    return {
        k: ("***REDACTED***" if k.lower() in SENSITIVE_HEADERS else v)
        for k, v in headers.items()
    }


def configure_logging(level: str = "INFO") -> logging.Logger:
    root = logging.getLogger(ROOT_LOGGER_NAME)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    if not root.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
        handler.setFormatter(formatter)
        root.addHandler(handler)
        root.propagate = False
    return root


def get_logger(name: str, level: str | None = None) -> logging.Logger:
    root = logging.getLogger(ROOT_LOGGER_NAME)
    if not root.handlers:
        configure_logging(os.getenv("LOG_LEVEL", "INFO"))
    logger = logging.getLogger(name)
    if level is not None:
        logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger
