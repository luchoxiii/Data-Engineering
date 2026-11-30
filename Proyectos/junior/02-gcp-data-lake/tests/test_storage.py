"""Pruebas unitarias para LocalStorageBackend."""

from __future__ import annotations

from pathlib import Path

import pytest

from gcp_data_lake.storage import LocalStorageBackend


def test_local_storage_upload_download_list_delete(tmp_path: Path) -> None:
    backend = LocalStorageBackend(tmp_path / "lake")

    backend.upload_bytes("raw/orders/a.csv", b"col1,col2\n1,2\n")
    backend.upload_bytes("raw/orders/sub/b.json", b"[]")

    assert backend.download_bytes("raw/orders/a.csv") == b"col1,col2\n1,2\n"
    assert backend.list_keys("raw/orders") == [
        "raw/orders/a.csv",
        "raw/orders/sub/b.json",
    ]

    deleted = backend.delete_prefix("raw/orders")
    assert deleted == 2
    assert backend.list_keys("raw/orders") == []


def test_local_storage_missing_object_raises(tmp_path: Path) -> None:
    backend = LocalStorageBackend(tmp_path / "lake")
    with pytest.raises(FileNotFoundError):
        backend.download_bytes("raw/does_not_exist.csv")
