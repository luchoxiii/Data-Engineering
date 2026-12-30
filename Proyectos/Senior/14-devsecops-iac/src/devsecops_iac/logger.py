"""Logging estructurado UTC sin sobrescribir LOG_LEVEL (OWASP A09)."""

from __future__ import annotations

import logging
import os
import sys
import time

ROOT_LOGGER_NAME = "devsecops_iac"


def configure_logging(level: str = "INFO") -> logging.Logger:
    root = logging.getLogger(ROOT_LOGGER_NAME)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        formatter.converter = time.gmtime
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
