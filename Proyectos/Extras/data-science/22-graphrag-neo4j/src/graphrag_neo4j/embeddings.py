"""Generador de embeddings L2-normalizados (local_hash determinístico 128d o sentence-transformers)."""

from __future__ import annotations

import hashlib
import math
import re
import unicodedata
from typing import Protocol

TOKEN_RE = re.compile(r"[a-z0-9_]{2,}")
STOPWORDS = frozenset(
    {
        "el", "la", "los", "las", "de", "del", "en", "con", "por", "para", "que", "como", "cual",
        "una", "uno", "unos", "sobre", "desde", "hacia", "the", "and", "for", "with", "from", "that",
        "this", "what", "which", "who", "are", "was", "were", "into", "their", "our",
    }
)


def normalize_text(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text.lower())
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return ascii_only


def tokenize_for_embedding(text: str) -> list[str]:
    norm = normalize_text(text)
    tokens = [t for t in TOKEN_RE.findall(norm) if t not in STOPWORDS]
    bigrams = [f"{tokens[i]}_{tokens[i + 1]}" for i in range(len(tokens) - 1)]
    return tokens + bigrams


def cosine_similarity(v1: list[float], v2: list[float]) -> float:
    if not v1 or len(v1) != len(v2):
        return 0.0
    dot = sum(a * b for a, b in zip(v1, v2))
    n1 = math.sqrt(sum(a * a for a in v1))
    n2 = math.sqrt(sum(b * b for b in v2))
    if n1 <= 1e-12 or n2 <= 1e-12:
        return 0.0
    return max(-1.0, min(1.0, dot / (n1 * n2)))


class EmbeddingProvider(Protocol):
    dim: int

    def embed(self, text: str) -> list[float]: ...


class LocalHashEmbedder:
    """Embedder determinístico sin descargas externas (hashing semántico de tokens/n-gramas normalizado L2)."""

    def __init__(self, dim: int = 128) -> None:
        if not (32 <= dim <= 4096):
            raise ValueError(f"dim fuera de rango [32, 4096]: {dim}")
        self.dim = dim

    def embed(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        features = tokenize_for_embedding(text)
        if not features:
            return vec
        for feat in features:
            digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            val = int.from_bytes(digest, "big")
            idx = val % self.dim
            sign = 1.0 if ((val >> 8) & 1) == 0 else -1.0
            weight = 1.5 if "_" in feat else 1.0
            vec[idx] += sign * weight
        norm = math.sqrt(sum(x * x for x in vec))
        if norm <= 1e-12:
            return vec
        return [round(x / norm, 6) for x in vec]


class SentenceTransformersEmbedder:
    """Adaptador real de sentence-transformers (fail-fast si no está instalado)."""

    def __init__(self, model_name: str = "all-MiniLM-L6-v2") -> None:
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError as exc:
            raise RuntimeError(
                "EMBEDDING_MODE='sentence_transformers' requiere instalar `pip install -e .[embeddings]`. "
                "Sin fallback silencioso a local_hash."
            ) from exc
        self._model = SentenceTransformer(model_name)
        self.dim = int(self._model.get_sentence_embedding_dimension())

    def embed(self, text: str) -> list[float]:
        raw = self._model.encode(text, normalize_embeddings=True)
        return [round(float(x), 6) for x in raw.tolist()]


def build_embedder(mode: str, *, dim: int = 128, model_name: str = "all-MiniLM-L6-v2") -> EmbeddingProvider:
    if mode == "local_hash":
        return LocalHashEmbedder(dim=dim)
    if mode == "sentence_transformers":
        return SentenceTransformersEmbedder(model_name=model_name)
    raise ValueError(f"EMBEDDING_MODE no soportado: '{mode}'")
