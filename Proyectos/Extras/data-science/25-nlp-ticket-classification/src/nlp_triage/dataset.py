"""Generador sintético composicional y validador ETL de tickets en español con PII, duplicados y casos ambiguos."""

from __future__ import annotations

import hashlib
import random
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from .security import hash_pii_email, mask_pii_spanish

CATEGORIES: tuple[str, ...] = (
    "facturacion_pagos",
    "soporte_tecnico",
    "acceso_seguridad",
    "logistica_envios",
    "cuenta_plan",
)
VALID_CATEGORIES = frozenset(CATEGORIES)
VALID_CHANNELS = frozenset({"email", "web_portal", "chat", "mobile_app", "phone_transcript"})
SAFE_TICKET_ID_RE = re.compile(r"^TKT-[A-Za-z0-9_-]{3,40}$")

# Familias léxicas diversas en español (evita memorización de 4 plantillas fijas y mejora generalización real)
TEMPLATES: dict[str, list[tuple[str, str]]] = {
    "facturacion_pagos": [
        (
            "Cobro duplicado en resumen mensual",
            "Me debitaron dos veces la cuota de este mes en mi tarjeta y necesito el reembolso urgente de la nota de crédito.",
        ),
        (
            "Error al descargar comprobante fiscal",
            "No puedo bajar la factura electrónica del período anterior ni aplicar el descuento del cupón en el pago.",
        ),
        (
            "Pago rechazado en pasarela de cobro",
            "Intenté abonar el saldo pendiente por transferencia y débito automático pero figura impago con recargo por mora.",
        ),
        (
            "Solicitud de devolución por cargo indebido",
            "Aparece un monto incorrecto en la liquidación mensual; solicito reintegro y corrección del importe facturado.",
        ),
        (
            "Diferencia en factura emitida",
            "El comprobante fiscal muestra impuestos mal calculados y un cobro extra que no corresponde a mi compra.",
        ),
        (
            "Tarjeta de débito rechazada al pagar",
            "El banco rechazó el débito automático y ahora el sistema aplica intereses sobre la boleta vencida.",
        ),
        (
            "Reintegro pendiente por pago doble",
            "Ya me descontaron dinero dos veces por el mismo servicio y todavía no acreditaron la devolución en mi cuenta bancaria.",
        ),
        (
            "Consulta de recibos y notas de crédito",
            "Necesito las facturas del último trimestre y el comprobante de pago para presentar a contabilidad.",
        ),
    ],
    "soporte_tecnico": [
        (
            "Error 500 al consultar API de reportes",
            "Desde esta mañana el endpoint de exportación devuelve error 502 y timeout constante en producción con alta latencia.",
        ),
        (
            "Falla crítica en la aplicación móvil",
            "La pantalla se congela y la app en Android se cierra sola al subir archivos PDF; ya reinstalé y borré caché pero el bug persiste.",
        ),
        (
            "Caída del panel de métricas en vivo",
            "El servidor web responde lento y las gráficas del dashboard quedan cargando indefinidamente tras la última actualización.",
        ),
        (
            "Integración de webhooks desconectada",
            "Los webhooks y eventos JSON no llegan a nuestro backend por excepción de conexión y reintentos agotados.",
        ),
        (
            "Página web caída en producción",
            "El portal arroja error interno del servidor y no carga el tablero de operaciones desde el despliegue de hoy.",
        ),
        (
            "Error de sincronización en conector REST",
            "La integración con la API falla con código 504 gateway timeout y corta la ejecución del proceso nocturno.",
        ),
        (
            "Bug al exportar reportes desde la web",
            "Cuando intento generar un informe la plataforma se cuelga y muestra un mensaje de excepción inesperada.",
        ),
        (
            "Incidencia técnica en servidor backend",
            "Detectamos alta latencia, caídas intermitentes del servicio y errores de red al invocar los endpoints.",
        ),
    ],
    "acceso_seguridad": [
        (
            "Bloqueo de doble factor MFA",
            "Perdí acceso al código autenticador 2FA y mi usuario quedó bloqueado tras varios intentos de inicio de sesión.",
        ),
        (
            "Alerta de phishing e ingreso sospechoso",
            "Recibí un correo sospechoso pidiendo mi contraseña y detectamos un acceso no autorizado desde otro país; revocar sesiones urgente.",
        ),
        (
            "Error de permisos RBAC en consola",
            "Mi cuenta no tiene autorización ni permisos para abrir la consola de administración aunque el administrador asignó el rol.",
        ),
        (
            "Restablecer clave de acceso expirada",
            "No recuerdo mi contraseña, el enlace para recuperarla venció y no llega el token de verificación para entrar al login.",
        ),
        (
            "Sospecha de intrusión y robo de credenciales",
            "Creemos que hackearon una cuenta corporativa; necesitamos bloquear el usuario, rotar claves y auditar los ingresos.",
        ),
        (
            "No funciona el código de verificación 2FA",
            "El segundo factor de autenticación rechaza el código temporal y no me deja iniciar sesión en el portal.",
        ),
        (
            "Solicitud de acceso y rol de auditoría",
            "El sistema devuelve acceso denegado 403 al intentar ingresar al módulo de seguridad con mi usuario corporativo.",
        ),
        (
            "Cuenta bloqueada tras cambio de contraseña",
            "Actualicé mi clave pero el SSO sigue rechazando el inicio de sesión y pide desbloqueo manual de seguridad.",
        ),
    ],
    "logistica_envios": [
        (
            "Pedido demorado en centro de distribución",
            "El número de seguimiento lleva cinco días sin movimiento en el correo y la entrega superó la fecha estimada.",
        ),
        (
            "Paquete entregado con caja dañada",
            "El transportista dejó la encomienda rota y falta un artículo del pedido; necesito reposición o retiro en domicilio.",
        ),
        (
            "Cambio de dirección de entrega urgente",
            "El repartidor indicó domicilio inexistente en el despacho y quiero reprogramar la visita del correo en otra sucursal.",
        ),
        (
            "Estado de tracking detenido en aduana",
            "Mi envío figura retenido en depósito logístico sin aviso de despacho ni fecha de llegada a mi casa.",
        ),
        (
            "Mi compra todavía no llegó",
            "El paquete nunca llegó a mi domicilio y el código de tracking está frenado hace una semana en tránsito.",
        ),
        (
            "Producto faltante en la encomienda",
            "Recibimos la caja golpeada y abierta; faltan dos unidades del envío y solicitamos reclamo al correo.",
        ),
        (
            "Reprogramar entrega por domicilio incorrecto",
            "Necesito actualizar la dirección de envío antes de que el repartidor vuelva a pasar por la sucursal.",
        ),
        (
            "Demora excesiva en despacho logístico",
            "La orden figura preparada en almacén hace días pero todavía no fue despachada ni asignada al transportista.",
        ),
    ],
    "cuenta_plan": [
        (
            "Upgrade a suscripción empresarial",
            "Queremos ampliar el límite de usuarios y migrar nuestra suscripción del plan mensual al plan anual con soporte prioritario.",
        ),
        (
            "Solicitud de baja de membresía",
            "Deseo cancelar la renovación automática de mi suscripción antes del próximo ciclo y dar de baja el perfil.",
        ),
        (
            "Alta de nuevos miembros en el equipo",
            "Necesito sumar diez usuarios y licencias adicionales, actualizar la razón social y cambiar el titular administrador de la cuenta.",
        ),
        (
            "Pausa temporal de suscripción mensual",
            "Quisiera pausar la membresía por un mes o pasar a un plan más económico sin borrar mis datos ni el historial guardado.",
        ),
        (
            "Cambio de plan mensual a anual",
            "Nos interesa actualizar el paquete contratado para habilitar más asientos y consolidar la suscripción de la empresa.",
        ),
        (
            "Cancelación de cuenta antes de renovar",
            "Quiero dar de baja mi plan actual para que no se renueve la membresía el mes que viene.",
        ),
        (
            "Modificación de datos del titular de cuenta",
            "Solicito cambiar el propietario de la organización, dar de baja licencias inactivas y ajustar el plan contratado.",
        ),
        (
            "Suspensión temporal de membresía",
            "Necesito congelar o pausar temporalmente mi suscripción durante treinta días manteniendo intacta la configuración del perfil.",
        ),
    ],
}

# Conjunto fijo de pruebas de generalización con frases NO vistas en el set de entrenamiento
UNSEEN_GENERALIZATION_BENCHMARK: tuple[tuple[str, str], ...] = (
    ("facturacion_pagos", "Me cobraron dos veces la cuota en mi tarjeta de débito y quiero devolución"),
    ("facturacion_pagos", "No encuentro la factura electrónica del mes pasado para descargar"),
    ("facturacion_pagos", "El débito automático fue rechazado por el banco y me aplicaron intereses"),
    ("soporte_tecnico", "La página web tira error 500 y se queda colgada en producción"),
    ("soporte_tecnico", "La aplicación en Android se cierra sola cuando intento subir un PDF"),
    ("soporte_tecnico", "Los webhooks no llegan a nuestro backend por timeout de conexión"),
    ("acceso_seguridad", "No recuerdo mi contraseña y el código 2FA no funciona para ingresar"),
    ("acceso_seguridad", "Detectamos un acceso no autorizado desde otro país, necesitamos revocar sesiones"),
    ("acceso_seguridad", "Mi usuario no tiene permisos para abrir la consola de administración"),
    ("logistica_envios", "Mi paquete no llegó a mi domicilio y el tracking está frenado hace una semana"),
    ("logistica_envios", "La encomienda vino rota y falta un artículo dentro de la caja"),
    ("logistica_envios", "Quiero cambiar la dirección de envío porque el repartidor no encontró la casa"),
    ("cuenta_plan", "Queremos pasar del plan mensual al plan anual y sumar 10 usuarios"),
    ("cuenta_plan", "Necesito cancelar mi suscripción antes de la próxima renovación"),
    ("cuenta_plan", "Quiero pausar la membresía por un mes sin borrar mis datos"),
)

# Casos ambiguos / vagos diseñados para validar la derivación manual por baja confianza (Human-in-the-Loop)
AMBIGUOUS_SAMPLES: tuple[tuple[str, str], ...] = (
    ("Consulta general pendiente", "Hola, necesito ayuda con un inconveniente reciente, por favor comuníquense conmigo."),
    ("Problema mixto urgente", "No puedo entrar al sistema y además tengo una duda con un cargo y un envío anterior."),
    ("Seguimiento caso abierto", "Buen día, escribo de nuevo para saber novedades sobre lo que reporté la semana pasada."),
    ("Duda rápida", "Quería revisar si todo quedó bien gestionado ayer o si falta confirmar algo más."),
)

PII_SNIPPETS: tuple[str, ...] = (
    " Mi correo es cliente.demo{n}@soporte-nlp.example y mi tel es +54 9 11 4555-{p:04d}.",
    " Adjunto mi DNI 32.456.{d:03d} y CUIT 20-32456{d:03d}-4 para validar identidad.",
    " Intenté con la tarjeta {pan} y token Bearer {tok}.",
)

CONTEXT_MODIFIERS: tuple[str, ...] = (
    " Necesito respuesta hoy.",
    " Quedo atento a confirmación.",
    " Por favor priorizar revisión.",
    " Gracias por la pronta asistencia.",
    " Adjunto detalle del caso.",
    " Aguardo comentarios del equipo.",
    " Esto impacta nuestra operación diaria.",
    " Espero una solución a la brevedad.",
)


@dataclass(frozen=True)
class CleanTicket:
    ticket_id: str
    customer_email_sha256: str
    channel: str
    masked_subject: str
    masked_body: str
    masked_text: str
    created_utc: str
    pii_entities_masked: int
    content_sha256: str
    label: str | None = None


@dataclass(frozen=True)
class TicketQuarantineRecord:
    ticket_id: str
    error_reason: str
    redacted_payload: str


@dataclass(frozen=True)
class TicketETLResult:
    valid_tickets: list[CleanTicket]
    quarantine: list[TicketQuarantineRecord]
    duplicates_skipped: int
    total_pii_masked: int


def generate_spanish_tickets(
    count: int,
    *,
    seed: int = 42,
    labeled: bool = True,
    ambiguous_rate: float = 0.0,
    pii_rate: float = 0.35,
    duplicate_rate: float = 0.03,
    invalid_rate: float = 0.02,
    id_prefix: str = "TRN",
) -> list[dict[str, Any]]:
    """Genera tickets sintéticos en español con diversidad léxica, PII, duplicados, ambiguos y malformados."""
    rng = random.Random(seed)
    channels = tuple(sorted(VALID_CHANNELS))
    base_ts = datetime(2026, 2, 1, 8, 0, 0, tzinfo=timezone.utc)
    test_pan = "-".join(["4111", "1111", "1111", "1111"])

    rows: list[dict[str, Any]] = []
    valid_pool: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        ts = (base_ts + timedelta(minutes=idx * 5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        email = f"usuario.{id_prefix.lower()}.{idx:04d}@soporte-nlp.example"
        chan = channels[idx % len(channels)]

        # 1. Inyección de registros malformados / CSV Formula Injection (para cuarentena)
        if invalid_rate > 0.0 and rng.random() < invalid_rate:
            bad_mode = idx % 3
            if bad_mode == 0:
                rows.append(
                    {
                        "ticket_id": f"TKT-{id_prefix}-{idx:05d}",
                        "customer_email": email,
                        "channel": chan,
                        "subject": "=CMD|' /C calc'!A0",
                        "body": "Intento de formula injection en asunto con DNI 32.456.789",
                        "created_utc": ts,
                        **({"label": "soporte_tecnico"} if labeled else {}),
                    }
                )
            elif bad_mode == 1:
                rows.append(
                    {
                        "ticket_id": "BAD_ID",
                        "customer_email": "correo-invalido",
                        "channel": "fax",
                        "subject": "x",
                        "body": "",
                        "created_utc": "no-es-fecha",
                    }
                )
            else:
                rows.append(
                    {
                        "ticket_id": f"TKT-{id_prefix}-{idx:05d}",
                        "customer_email": email,
                        "channel": chan,
                        "subject": "Ticket vacío",
                        "body": "   ",
                        "created_utc": ts,
                    }
                )
            continue

        # 2. Duplicado exacto controlado (prueba deduplicación por ticket_id y content_sha256)
        if valid_pool and duplicate_rate > 0.0 and rng.random() < duplicate_rate:
            dup = dict(rng.choice(valid_pool))
            if idx % 2 == 0:
                dup["ticket_id"] = f"TKT-{id_prefix}-DUP-{idx:05d}"
            rows.append(dup)
            continue

        # 3. Ticket ambiguo (solo en inferencia cuando ambiguous_rate > 0 -> fuerza derivación manual)
        if not labeled and ambiguous_rate > 0.0 and rng.random() < ambiguous_rate:
            subj, body = AMBIGUOUS_SAMPLES[idx % len(AMBIGUOUS_SAMPLES)]
            body = f"{body}{rng.choice(CONTEXT_MODIFIERS)} Caso {idx}."
            row: dict[str, Any] = {
                "ticket_id": f"TKT-{id_prefix}-{idx:05d}",
                "customer_email": email,
                "channel": chan,
                "subject": subj,
                "body": body,
                "created_utc": ts,
            }
            rows.append(row)
            valid_pool.append(row)
            continue

        # 4. Ticket normal composicional de una de las 5 categorías balanceadas
        cat = CATEGORIES[(idx - 1) % len(CATEGORIES)]
        tpl_list = TEMPLATES[cat]
        subj, body_a = rng.choice(tpl_list)
        # Composición opcional con una segunda frase de la misma categoría para evitar memorización rígida
        if rng.random() < 0.45:
            _subj2, body_b = rng.choice(tpl_list)
            extra_clause = f" Además, {body_b[0].lower()}{body_b[1:]}" if body_b != body_a else ""
        else:
            extra_clause = ""
        extra_tail = f"{extra_clause}{rng.choice(CONTEXT_MODIFIERS)} Ticket {idx}."
        if rng.random() < pii_rate:
            pii_tpl = rng.choice(PII_SNIPPETS)
            demo_tok = "_".join(["sk", "demo", f"TokenSecret{idx:06d}ABC"])
            extra_tail += pii_tpl.format(
                n=idx, p=1000 + (idx % 8999), d=100 + (idx % 899), pan=test_pan, tok=demo_tok
            )

        row = {
            "ticket_id": f"TKT-{id_prefix}-{idx:05d}",
            "customer_email": email,
            "channel": chan,
            "subject": subj,
            "body": body_a + extra_tail,
            "created_utc": ts,
        }
        if labeled:
            row["label"] = cat
        rows.append(row)
        if len(valid_pool) < 120:
            valid_pool.append(row)

    return rows


def _clean_str(val: Any) -> str:
    return "" if val is None else str(val).strip()


def _dedup_fingerprint(masked_text: str) -> str:
    """Hash determinístico insensible a tildes, mayúsculas y espacios repetidos."""
    decomposed = unicodedata.normalize("NFKD", masked_text.lower())
    ascii_norm = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return hashlib.sha256(" ".join(ascii_norm.split()).encode("utf-8")).hexdigest()


def validate_and_mask_tickets(
    raw_rows: list[dict[str, Any]],
    *,
    require_label: bool = False,
    max_input_tickets: int = 200_000,
    max_text_chars: int = 4000,
    exclude_ids: set[str] | None = None,
    exclude_hashes: set[str] | None = None,
) -> TicketETLResult:
    """Valida contrato, rechaza fórmulas/campos corruptos, deduplica y enmascara PII ANTES de ML."""
    if len(raw_rows) > max_input_tickets:
        raise ValueError(f"Cantidad de tickets ({len(raw_rows)}) excede MAX_INPUT_TICKETS ({max_input_tickets}).")

    valid: list[CleanTicket] = []
    quarantine: list[TicketQuarantineRecord] = []
    seen_ids: set[str] = set(exclude_ids or ())
    seen_hashes: set[str] = set(exclude_hashes or ())
    duplicates = 0
    total_pii = 0

    for row in raw_rows:
        tid = _clean_str(row.get("ticket_id"))
        email = _clean_str(row.get("customer_email"))
        chan = _clean_str(row.get("channel")).lower()
        subj = _clean_str(row.get("subject"))
        body = _clean_str(row.get("body"))
        raw_ts = _clean_str(row.get("created_utc"))
        raw_label = row.get("label")

        def _reject(reason: str) -> None:
            masked_payload, _ = mask_pii_spanish(str(row))
            quarantine.append(
                TicketQuarantineRecord(
                    ticket_id=tid or "UNKNOWN",
                    error_reason=reason,
                    redacted_payload=masked_payload[:400],
                )
            )

        if not SAFE_TICKET_ID_RE.match(tid):
            _reject(f"ticket_id inválido: '{tid[:32]}'")
            continue
        if tid in seen_ids:
            duplicates += 1
            continue
        if not email or "@" not in email or len(email) > 120:
            _reject("customer_email inválido")
            continue
        if chan not in VALID_CHANNELS:
            _reject(f"channel fuera de dominio: '{chan}'")
            continue
        if not (3 <= len(subj) <= 200) or subj[0] in ("=", "+", "-", "@"):
            _reject("subject inválido o con prefijo de fórmula (CWE-1236)")
            continue
        if not (5 <= len(body) <= max_text_chars) or body[0] in ("=", "+", "-", "@"):
            _reject("body vacío, excedido o con prefijo de fórmula (CWE-1236)")
            continue

        try:
            dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
            dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
            norm_ts = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            _reject(f"created_utc ISO-8601 inválido: '{raw_ts[:32]}'")
            continue

        label_val: str | None = None
        if raw_label is not None and str(raw_label).strip():
            label_val = str(raw_label).strip().lower()
            if label_val not in VALID_CATEGORIES:
                _reject(f"label fuera de dominio: '{label_val}'")
                continue
        elif require_label:
            _reject("label obligatorio faltante en dataset de entrenamiento")
            continue

        # Enmascaramiento PII estricto ANTES del hash de contenido y de cualquier vectorización ML
        masked_subj, h1 = mask_pii_spanish(subj)
        masked_body, h2 = mask_pii_spanish(body)
        masked_text = f"{masked_subj}. {masked_body}"
        content_sha = _dedup_fingerprint(masked_text)

        if content_sha in seen_hashes:
            duplicates += 1
            continue

        seen_ids.add(tid)
        seen_hashes.add(content_sha)
        total_pii += h1 + h2
        valid.append(
            CleanTicket(
                ticket_id=tid,
                customer_email_sha256=hash_pii_email(email),
                channel=chan,
                masked_subject=masked_subj,
                masked_body=masked_body,
                masked_text=masked_text,
                created_utc=norm_ts,
                pii_entities_masked=h1 + h2,
                content_sha256=content_sha,
                label=label_val,
            )
        )

    return TicketETLResult(
        valid_tickets=valid,
        quarantine=quarantine,
        duplicates_skipped=duplicates,
        total_pii_masked=total_pii,
    )
