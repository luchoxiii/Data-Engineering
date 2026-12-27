"""Interfaz Python (ctypes) hacia la biblioteca nativa en Rust `portfolio_fast_core`."""

from __future__ import annotations

import array
import ctypes
import struct
import sys
from pathlib import Path
from typing import Iterable, Sequence


class _RustBuffer(ctypes.Structure):
    _fields_ = [
        ("ptr", ctypes.POINTER(ctypes.c_uint8)),
        ("len", ctypes.c_size_t),
        ("cap", ctypes.c_size_t),
    ]


def _find_library() -> Path:
    pkg_dir = Path(__file__).resolve().parent
    if sys.platform == "win32":
        candidates = [
            pkg_dir / "portfolio_fast_core.dll",
            pkg_dir.parents[1] / "target" / "release" / "portfolio_fast_core.dll",
        ]
    elif sys.platform == "darwin":
        candidates = [
            pkg_dir / "libportfolio_fast_core.dylib",
            pkg_dir.parents[1] / "target" / "release" / "libportfolio_fast_core.dylib",
        ]
    else:
        candidates = [
            pkg_dir / "libportfolio_fast_core.so",
            pkg_dir.parents[1] / "target" / "release" / "libportfolio_fast_core.so",
        ]
    for cand in candidates:
        if cand.exists():
            return cand
    raise ImportError(f"Biblioteca nativa Rust no encontrada en: {candidates}")


try:
    _LIB_PATH = _find_library()
    _LIB = ctypes.CDLL(str(_LIB_PATH))
except OSError as exc:
    raise ImportError(f"No se pudo cargar la biblioteca nativa Rust '{exc}'") from exc

_LIB.pfc_free_buffer.argtypes = [_RustBuffer]
_LIB.pfc_free_buffer.restype = None

_LIB.pfc_crc32_partition.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32]
_LIB.pfc_crc32_partition.restype = ctypes.c_uint32

_LIB.pfc_sha256_hex.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint8]
_LIB.pfc_sha256_hex.restype = _RustBuffer

_LIB.pfc_sanitize_csv.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
_LIB.pfc_sanitize_csv.restype = _RustBuffer

_LIB.pfc_sanitize_csv_batch.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
_LIB.pfc_sanitize_csv_batch.restype = _RustBuffer

_LIB.pfc_hash_pii_batch.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
_LIB.pfc_hash_pii_batch.restype = _RustBuffer

_LIB.pfc_hash_partitions_batch.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32]
_LIB.pfc_hash_partitions_batch.restype = _RustBuffer

_LIB.pfc_salted_partitions_batch.argtypes = [
    ctypes.c_char_p,
    ctypes.c_size_t,
    ctypes.c_uint32,
    ctypes.c_uint32,
    ctypes.c_uint64,
]
_LIB.pfc_salted_partitions_batch.restype = _RustBuffer

_LIB.pfc_sanitize_csv_nul.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
_LIB.pfc_sanitize_csv_nul.restype = _RustBuffer

_LIB.pfc_hash_pii_nul.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
_LIB.pfc_hash_pii_nul.restype = _RustBuffer

_LIB.pfc_hash_partitions_nul.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32]
_LIB.pfc_hash_partitions_nul.restype = _RustBuffer

_LIB.pfc_salted_partitions_nul.argtypes = [
    ctypes.c_char_p,
    ctypes.c_size_t,
    ctypes.c_uint32,
    ctypes.c_uint32,
    ctypes.c_uint64,
]
_LIB.pfc_salted_partitions_nul.restype = _RustBuffer


def _consume_buffer(buf: _RustBuffer) -> bytes:
    try:
        if not buf.ptr or buf.len == 0:
            return b""
        return ctypes.string_at(buf.ptr, buf.len)
    finally:
        _LIB.pfc_free_buffer(buf)


def _pack_strings(items: Iterable[str]) -> bytes:
    chunks: list[bytes] = []
    pack_u32 = struct.Struct("<I").pack
    for s in items:
        b = s.encode("utf-8")
        chunks.append(pack_u32(len(b)))
        chunks.append(b)
    return b"".join(chunks)


def _unpack_strings(raw: bytes) -> list[str]:
    out: list[str] = []
    pos = 0
    total = len(raw)
    unpack_u32 = struct.Struct("<I").unpack_from
    while pos < total:
        (ln,) = unpack_u32(raw, pos)
        pos += 4
        out.append(raw[pos : pos + ln].decode("utf-8"))
        pos += ln
    return out


def crc32_partition(key: str, num_partitions: int) -> int:
    if num_partitions <= 0:
        raise ValueError("num_partitions debe ser > 0.")
    b = key.encode("utf-8")
    return int(_LIB.pfc_crc32_partition(b, len(b), num_partitions))


def sanitize_csv_value_rs(value: str) -> str:
    b = value.encode("utf-8")
    return _consume_buffer(_LIB.pfc_sanitize_csv(b, len(b))).decode("utf-8")


def _try_pack_nul(values: Sequence[str]) -> bytes | None:
    """Empaqueta strings en un único buffer separado por NUL a velocidad C (sin bucles Python)."""
    joined = "\x00".join(values)
    if joined.count("\x00") != len(values) - 1:
        return None
    raw = joined.encode("utf-8")
    return raw if raw else None


def _unpack_u32_list(raw: bytes) -> list[int]:
    arr = array.array("I")
    arr.frombytes(raw)
    if sys.byteorder != "little":
        arr.byteswap()
    return arr.tolist()


def sanitize_csv_batch(values: Sequence[str]) -> list[str]:
    if not values:
        return []
    nul_packed = _try_pack_nul(values)
    if nul_packed is not None:
        raw = _consume_buffer(_LIB.pfc_sanitize_csv_nul(nul_packed, len(nul_packed)))
        return raw.decode("utf-8").split("\x00")
    packed = _pack_strings(values)
    raw = _consume_buffer(_LIB.pfc_sanitize_csv_batch(packed, len(packed)))
    return _unpack_strings(raw)


def hash_pii_email_rs(email: str) -> str:
    b = email.encode("utf-8")
    return _consume_buffer(_LIB.pfc_sha256_hex(b, len(b), 1)).decode("ascii")


def hash_pii_batch(emails: Sequence[str]) -> list[str]:
    if not emails:
        return []
    nul_packed = _try_pack_nul(emails)
    if nul_packed is not None:
        raw = _consume_buffer(_LIB.pfc_hash_pii_nul(nul_packed, len(nul_packed)))
        return raw.decode("ascii").split("\x00")
    packed = _pack_strings(emails)
    raw = _consume_buffer(_LIB.pfc_hash_pii_batch(packed, len(packed)))
    return [raw[i : i + 64].decode("ascii") for i in range(0, len(raw), 64)]


def surrogate_key_rs(parts: Sequence[object]) -> str:
    payload = "|".join("_null_" if p is None else str(p) for p in parts).encode("utf-8")
    return _consume_buffer(_LIB.pfc_sha256_hex(payload, len(payload), 0)).decode("ascii")


def hash_partitions_batch(keys: Sequence[str], num_partitions: int) -> list[int]:
    if num_partitions <= 0:
        raise ValueError("num_partitions debe ser > 0.")
    if not keys:
        return []
    nul_packed = _try_pack_nul(keys)
    if nul_packed is not None:
        raw = _consume_buffer(_LIB.pfc_hash_partitions_nul(nul_packed, len(nul_packed), num_partitions))
        return _unpack_u32_list(raw)
    packed = _pack_strings(keys)
    raw = _consume_buffer(_LIB.pfc_hash_partitions_batch(packed, len(packed), num_partitions))
    return _unpack_u32_list(raw)


def salted_hash_partitions_batch(
    keys: Sequence[str],
    num_partitions: int,
    salt_buckets: int,
    seed: int = 42,
) -> list[int]:
    if num_partitions <= 0 or salt_buckets <= 0:
        raise ValueError("num_partitions y salt_buckets deben ser > 0.")
    if not keys:
        return []
    nul_packed = _try_pack_nul(keys)
    if nul_packed is not None:
        raw = _consume_buffer(
            _LIB.pfc_salted_partitions_nul(nul_packed, len(nul_packed), num_partitions, salt_buckets, seed)
        )
        return _unpack_u32_list(raw)
    packed = _pack_strings(keys)
    raw = _consume_buffer(
        _LIB.pfc_salted_partitions_batch(packed, len(packed), num_partitions, salt_buckets, seed)
    )
    return _unpack_u32_list(raw)


__all__ = [
    "crc32_partition",
    "hash_partitions_batch",
    "hash_pii_batch",
    "hash_pii_email_rs",
    "salted_hash_partitions_batch",
    "sanitize_csv_batch",
    "sanitize_csv_value_rs",
    "surrogate_key_rs",
]
