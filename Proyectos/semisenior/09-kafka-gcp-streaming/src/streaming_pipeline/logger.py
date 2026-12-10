"""Logging estructurado centralizado para streaming_pipeline (OWASP A09)."""

from __future__ import annotations

import logging
import sys

PACKAGE_LOGGER_NAME = "streaming_pipeline"
LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S"


def configure_logging(level: str = "INFO") -> logging.Logger:
    numeric = getattr(logging, level.upper(), logging.INFO)
    root = logging.getLogger(PACKAGE_LOGGER_NAME)
    root.setLevel(numeric)
    if not root.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT))
        root.addHandler(handler)
    else:
        for handler in root.handlers:
            handler.setLevel(numeric)
    root.propagate = False
    return root


def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    configure_logging(level)
    return logging.getLogger(name)
