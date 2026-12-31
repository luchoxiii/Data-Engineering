"""Síntesis de respuestas grounded con citas verificables [DOC-xxx#Cxx], abstención segura y adaptador LLM HTTPS."""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

from .config import GraphRAGConfig
from .graphrag_engine import RetrievalResult
from .security import redact_pii_text, validate_https_llm_url

CITATION_RE = re.compile(r"\[(DOC-[0-9]{3,6}#C[0-9]{2,4})\]")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Bloquea redirecciones HTTP 3xx para evitar bypass SSRF (OWASP A10 / CWE-918)."""

    def redirect_request(  # type: ignore[override]
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> Any:
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"Redirección HTTP {code} bloqueada por política anti-SSRF (CWE-918)",
            headers,
            fp,
        )


@dataclass(frozen=True)
class GroundedAnswer:
    query: str
    status: str  # "ANSWERED" | "INSUFFICIENT_EVIDENCE"
    answer: str
    citations: list[str]
    graph_paths_used: list[str]
    faithfulness_pct: float


def compute_citation_faithfulness(answer_text: str, valid_chunk_ids: set[str]) -> tuple[list[str], float]:
    """Verifica que el 100% de las citas [DOC-xxx#Cxx] emitidas pertenezcan al contexto recuperado."""
    cited = list(dict.fromkeys(CITATION_RE.findall(answer_text)))
    if not cited:
        return [], 0.0
    grounded = [c for c in cited if c in valid_chunk_ids]
    pct = round((len(grounded) / len(cited)) * 100.0, 2)
    return grounded, pct


def synthesize_grounded_answer(
    retrieval: RetrievalResult,
    config: GraphRAGConfig,
) -> GroundedAnswer:
    """Genera una respuesta estrictamente anclada en evidencia recuperada o se abstiene si no hay soporte."""
    valid_cids = {c.chunk_id for c in retrieval.chunks} | {t.source_chunk_id for t in retrieval.triples}
    if not retrieval.chunks and not retrieval.triples:
        return GroundedAnswer(
            query=retrieval.query,
            status="INSUFFICIENT_EVIDENCE",
            answer=(
                "Evidencia insuficiente en el grafo de conocimiento y los documentos indexados para responder "
                "sin especular (abstención segura activada)."
            ),
            citations=[],
            graph_paths_used=[],
            faithfulness_pct=100.0,
        )

    graph_paths: list[str] = []
    for t in retrieval.triples[:8]:
        graph_paths.append(
            f"{t.source_name} -[{t.relation_type}]-> {t.target_name} [{t.source_chunk_id}]"
        )

    if config.llm_mode == "openai_compatible":
        if not config.llm_endpoint_url or not config.llm_api_key:
            raise RuntimeError(
                "LLM_MODE='openai_compatible' requiere LLM_ENDPOINT_URL (HTTPS) y LLM_API_KEY en entorno."
            )
        safe_url = validate_https_llm_url(config.llm_endpoint_url, verify_dns=True)
        context_lines = [f"[{c.chunk_id}] {c.text}" for c in retrieval.chunks[:6]]
        if graph_paths:
            context_lines.append("Rutas del grafo de conocimiento:\n- " + "\n- ".join(graph_paths))
        body = json.dumps(
            {
                "model": config.llm_model,
                "temperature": 0.0,
                "messages": [
                    {
                        "role": "system",
                        "content": (
                            "Responde únicamente usando la evidencia proporcionada. "
                            "Incluye citas exactas con formato [DOC-xxx#Cxx] en cada afirmación. "
                            "Si falta evidencia, responde INSUFFICIENT_EVIDENCE."
                        ),
                    },
                    {
                        "role": "user",
                        "content": f"Pregunta: {retrieval.query}\n\nEvidencia:\n" + "\n".join(context_lines),
                    },
                ],
            }
        ).encode("utf-8")
        from urllib.parse import urlparse

        llm_host = (urlparse(safe_url).hostname or "").lower()
        req_headers = {"Content-Type": "application/json"}
        if llm_host.endswith((".openai.azure.com", ".cognitiveservices.azure.com")):
            # Azure OpenAI exige el encabezado `api-key` para autenticación con clave API
            req_headers["api-key"] = config.llm_api_key
        else:
            # OpenAI, GCP Vertex AI OpenAI-compatible, AWS Bedrock Gateway y vLLM usan Bearer
            req_headers["Authorization"] = f"Bearer {config.llm_api_key}"

        req = urllib.request.Request(
            safe_url,
            data=body,
            headers=req_headers,
            method="POST",
        )
        opener = urllib.request.build_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=20) as resp:  # noqa: S310 - URL validada HTTPS+DNS sin redirects (A10)
                data = json.loads(resp.read().decode("utf-8"))
            choices = data.get("choices")
            if not isinstance(choices, list) or not choices:
                raise RuntimeError("Respuesta LLM sin campo 'choices' válido.")
            raw_answer = redact_pii_text(str(choices[0]["message"]["content"]).strip())
        except (urllib.error.HTTPError, urllib.error.URLError, json.JSONDecodeError, KeyError, IndexError, TypeError) as exc:
            # Nunca exponer llm_api_key ni secretos en mensajes de error
            safe_err = redact_pii_text(str(exc)).replace(config.llm_api_key, "[REDACTED_KEY]") if config.llm_api_key else redact_pii_text(str(exc))
            raise RuntimeError(f"Error invocando LLM HTTPS ({safe_url}): {type(exc).__name__}: {safe_err}") from exc
        if "INSUFFICIENT_EVIDENCE" in raw_answer:
            return GroundedAnswer(
                query=retrieval.query,
                status="INSUFFICIENT_EVIDENCE",
                answer=raw_answer,
                citations=[],
                graph_paths_used=graph_paths,
                faithfulness_pct=100.0,
            )
        citations, faith = compute_citation_faithfulness(raw_answer, valid_cids)
        # Compuerta estricta anti-alucinación: nunca emitir ANSWERED sin citas 100% verificadas en evidencia recuperada
        if not citations or faith < 100.0:
            return GroundedAnswer(
                query=retrieval.query,
                status="INSUFFICIENT_EVIDENCE",
                answer=(
                    "Respuesta bloqueada por falta de citas verificables en la evidencia recuperada "
                    "(abstención segura anti-alucinación activada)."
                ),
                citations=[],
                graph_paths_used=graph_paths,
                faithfulness_pct=0.0,
            )
        return GroundedAnswer(
            query=retrieval.query,
            status="ANSWERED",
            answer=raw_answer,
            citations=citations,
            graph_paths_used=graph_paths,
            faithfulness_pct=faith,
        )

    # Modo grounded_extractive (local determinístico, 100% reproducible, cero alucinaciones)
    parts: list[str] = []
    if graph_paths:
        parts.append("Cadena verificada en el Grafo de Conocimiento: " + " ; ".join(graph_paths[:8]) + ".")
    for ch in retrieval.chunks[:3]:
        parts.append(f"Evidencia ({ch.doc_title}): {ch.text} [{ch.chunk_id}]")

    answer_text = " ".join(parts)
    citations, faith = compute_citation_faithfulness(answer_text, valid_cids)
    if not citations or faith < 100.0:
        return GroundedAnswer(
            query=retrieval.query,
            status="INSUFFICIENT_EVIDENCE",
            answer=(
                "Evidencia insuficiente con citas verificables en el grafo de conocimiento "
                "(abstención segura activada)."
            ),
            citations=[],
            graph_paths_used=graph_paths,
            faithfulness_pct=0.0,
        )
    return GroundedAnswer(
        query=retrieval.query,
        status="ANSWERED",
        answer=answer_text,
        citations=citations,
        graph_paths_used=graph_paths,
        faithfulness_pct=faith,
    )
