# `portfolio_fast_core` — Acelerador Nativo en Rust (`cdylib` + `ctypes`, cero dependencias externas)

Crate compartido en **Rust puro (`std`, cero dependencias externas en `Cargo.toml`)** compilado como biblioteca nativa (`portfolio_fast_core.dll` en Windows / `libportfolio_fast_core.so` en Linux / `libportfolio_fast_core.dylib` en macOS) con `opt-level = 3`, `lto = "thin"` y paralelismo multi-core (`std::thread::scope`), expuesto en proceso a Python vía `ctypes`.

Todos los proyectos consumidores implementan **fallback automático y transparente a Python puro** (con paridad verificada por pruebas unitarias) cuando la biblioteca nativa no está compilada o instalada en el entorno (por ejemplo, contenedores Linux ARM/x86 *rootless* mínimos).

---

## Arquitectura e integración FFI (`Python <-> Rust`)

```mermaid
flowchart LR
    PY["Módulos Python (src/*/security.py)<br/>Fallback portátil Python puro si no hay binario"] -->|"try: from portfolio_fast_core import ..."| BIND["Wrapper ctypes<br/>rust_core/python/portfolio_fast_core/"]
    BIND -->|"FFI C-ABI in-process"| LIB["Binario Nativo Rust (cdylib · LTO)<br/>portfolio_fast_core.{dll,so,dylib}"]
    LIB -->|"std::thread::scope"| OPS["SHA-256 PII · CWE-1236 CSV<br/>CRC32 Particiones · Salting · Surrogate Key"]
```

---

## Catálogo de funciones exportadas (`C-ABI` / Python)

| Función Python | Algoritmo / Estándar | Uso principal en el portafolio |
| :--- | :--- | :--- |
| `sanitize_csv_value_rs(s)` / `sanitize_csv_batch(seq)` | OWASP **CWE-1236** (preserva números negativos puros; neutraliza `=`, `+`, `-`, `@`, `\t`, `\r`, `\n` con o sin espacios Unicode iniciales) | Exportación segura de CSVs y cuarentenas en 25 proyectos |
| `hash_pii_email_rs(s)` / `hash_pii_batch(seq)` | **FIPS 180-4 SHA-256** (trim + lowercase, lotes multi-hilo) | Pseudonimización determinista de PII (GDPR / PCI-DSS) |
| `crc32_partition(key, n)` / `hash_partitions_batch(keys, n)` | **IEEE 802.3 CRC32** determinista | Particionado estable de eventos Kafka / Kinesis / Spark |
| `salted_hash_partitions_batch(keys, n, salt_buckets)` | CRC32 con *salting* paralelo multi-hilo | Mitigación de *data skew* en Spark (`08-spark-processing`) |
| `surrogate_key_rs(parts)` | SHA-256 determinista con paridad byte-a-byte frente a `dbt/macros/surrogate_key.sql` | Llaves subrogadas dimensionales (`07-bigquery-warehouse`, `18-financial-warehouse`) |

---

## Matriz de proyectos consumidores (`25/28` con integración activa)

| Nivel | Proyectos que integran `portfolio_fast_core` | Aceleradores Rust adicionales |
| :--- | :--- | :--- |
| **Junior (`01`–`05`)** | `01-retail-etl`, `02-gcp-data-lake`, `04-retail-data-warehouse` | *(03 y 05 son 100% Python/Cloud-native I/O-bound; integración opcional documentada)* |
| **Semi-Senior (`06`–`10`)** | `07-bigquery-warehouse`, `08-spark-processing`, `09-kafka-gcp-streaming`, `10-dataops-orchestration` | **`Polars`** (`08`), **`orjson`** (`09`) · *(06 ejecuta nativo en Databricks Photon/JVM)* |
| **Senior (`11`–`15`)** | `11-multicloud-lakehouse`, `12-fintech-realtime-platform`, `13-enterprise-data-governance`, `14-devsecops-iac`, `15-enterprise-data-platform` | **`orjson`** (`11`, `12`) |
| **Extras (`16`–`28`)** | **Todos los 13 proyectos (`16`–`28`):** `16`–`20`, `21`, `22`, `23`, `24`, `25`, `26`, `27`, `28` | **`orjson`** (`21`, `22`, `24`, `25`, `26`, `27`, `28`) |

---

## Compilación, pruebas e instalación (Windows · Linux · macOS)

### Windows (PowerShell 5.1+)

```powershell
# Desde Proyectos/rust_core/
cargo test
cargo build --release
Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force

# Instalar en el .venv de cualquier proyecto (ejemplo: 16-ecommerce-data-lake)
..\projects\extras\advanced\16-ecommerce-data-lake\.venv\Scripts\pip.exe install --no-deps --no-build-isolation .
```

### Linux / macOS / Contenedores (Docker y Podman)

```bash
# Desde Proyectos/rust_core/
cargo test
cargo build --release

# Linux (.so)
cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/
# macOS (.dylib)
# cp target/release/libportfolio_fast_core.dylib python/portfolio_fast_core/

# Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation .
```

### Verificación rápida de estado en tiempo de ejecución

Cada proyecto consumidor reporta automáticamente en `--json-summary` (o mediante `rust_acceleration_status()` en `src/<paquete>/security.py`) si está usando el binario nativo en Rust o el fallback portátil en Python puro:

```python
from <paquete>.security import rust_acceleration_status
print(rust_acceleration_status())  # {"portfolio_fast_core": True, ...}
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Publicado bajo **[MIT License](../LICENSE)** (`Copyright (c) 2026 Lucho (@luchoxiii)`).
