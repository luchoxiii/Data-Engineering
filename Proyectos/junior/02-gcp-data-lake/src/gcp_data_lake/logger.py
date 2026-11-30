"""Configuración de logging estructurado para el Data Lake."""

from __future__ import annotations

import logging
import sys

ROOT_LOGGER_NAME = "gcp_data_lake"


def configure_logging(level: str = "INFO") -> logging.Logger:
    """Configura el logger raíz del paquete para que LOG_LEVEL aplique a todos los submódulos."""
    root = logging.getLogger(ROOT_LOGGER_NAME)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root.setLevel(numeric_level)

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
    configure_logging(level or "INFO")
    logger = logging.getLogger(name)
    if level is not None:
        logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger
