"""Fixtures compartidas para la suite de pruebas de 02-gcp-data-lake."""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture
def project_source_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "data" / "source"
