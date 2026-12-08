# Arquitectura Empresarial Multi-Cloud, Matriz de Decisiones y Continuidad (DR/BCP)

## 1. Requisitos Funcionales y No Funcionales

### Requisitos Funcionales (RF)
- **RF-01 Ingesta multi-cloud nativa:** ingerir datos heterogéneos (CSV, JSONL, Parquet) desde **AWS S3**, **Azure ADLS Gen2** y **GCP GCS** sin duplicar lógica de transformación.
- **RF-02 Separación almacenamiento / cómputo / consumo:** almacenamiento sobre Object Storage de cada nube; cómputo elástico en Databricks / Spark / Dataproc; consumo abierto desde SQL Warehouses, BigQuery, Trino y BI.
- **RF-03 Interoperabilidad Open Table Format:** soportar **Delta Lake** y **Apache Iceberg v2** (patrón **UniForm / Apache XTable** sobre los mismos archivos Parquet físicos, cero duplicación de datos).
- **RF-04 Catálogo y gobierno central:** linaje cross-cloud, versionado de snapshots, RBAC/ABAC por rol, pseudonimización PII `SHA-256` y enmascaramiento en cuarentena.
- **RF-05 Infraestructura como Código reproducible:** provisión controlada con módulos **Terraform** endurecidos (cifrado KMS/CMEK, acceso público bloqueado, TLS 1.2+, IAM least-privilege).

### Requisitos No Funcionales (RNF)
- **Portabilidad y anti lock-in:** cero formatos propietarios cerrados; metadatos estándar Delta + Iceberg sobre Apache Parquet.
- **Seguridad Zero-Trust (OWASP + CIS Benchmarks):** identidad federada sin claves estáticas (AWS IAM Roles/OIDC, Azure Managed Identity, GCP Workload Identity Federation), tráfico privado vía AWS PrivateLink / Azure Private Link / GCP Private Service Connect.
- **Resiliencia y DR/BCP:** RPO ≤ 15 min (replicación asíncrona de metadatos y particiones críticas), RTO ≤ 60 min (failover activo-pasivo hacia nube secundaria leyendo el catálogo federado).
- **Eficiencia FinOps:** minimizar tráfico de **egress inter-cloud** procesando cerca del dato (compute-to-data) y replicando únicamente la capa **Gold** compactada.

---

## 2. Arquitectura Lógica y Física Multi-Cloud

```text
  ┌─────────────────────┐   ┌─────────────────────┐   ┌─────────────────────┐
  │       AWS S3        │   │    Azure ADLS Gen2  │   │       GCP GCS       │
  │  (KMS + BlockPub)   │   │  (HNS + TLS 1.2+)   │   │ (CMEK + UniformIAM) │
  └──────────┬──────────┘   └──────────┬──────────┘   └──────────┬──────────┘
             │                         │                         │
             └────────────────────┬────┴─────────────────────────┘
                                  ▼  (PrivateLink / PSC / OIDC Federation)
                  ┌──────────────────────────────────────────┐
                  │   CAPA STORAGE LAKEHOUSE (Parquet + ACID) │
                  │  Bronze (Raw) -> Silver (Dedup/PII) -> Gold│
                  │   Metadatos Duales: Delta Log + Iceberg v2 │
                  └───────────────────┬──────────────────────┘
                                      │
          ┌───────────────────────────┼───────────────────────────┐
          ▼                           ▼                           ▼
   Databricks SQL / Spark      BigQuery BigLake /          Trino / Snowflake /
   (Lectura Delta nativa)      Dataproc (Iceberg v2)       BI Federado (Gold)
                                      │
                                      ▼
            ┌──────────────────────────────────────────────────┐
            │   CATÁLOGO Y GOBIERNO CENTRAL (Unity / REST)     │
            │   RBAC/ABAC · Linaje · Auditoría · Snapshots     │
            └──────────────────────────────────────────────────┘
```

---

## 3. Matriz de Decisiones: Delta Lake vs Apache Iceberg vs Estrategia Híbrida (UniForm / XTable)

| Criterio técnico | Delta Lake (3.x) | Apache Iceberg (v2) | Híbrido UniForm / XTable (Elegido) |
|---|---|---|---|
| **Transacciones ACID + Time Travel** | Excelente (Optimistic Concurrency + `_delta_log`) | Excelente (Snapshot isolation + `metadata.json`) | **Excelente (ambos protocolos sincronizados)** |
| **Integración con Databricks / Spark** | Nativa óptima (Liquid Clustering, Photon) | Soportada vía catálogo Iceberg | **Nativa en Databricks (escribe Delta, expone Iceberg)** |
| **Interoperabilidad BigQuery / Snowflake / Trino / Athena** | Requiere conectores o UniForm | **Nativa de primera clase en todos los motores** | **Nativa universal sin copiar archivos Parquet** |
| **Evolución de esquema y particionado oculto** | Column Mapping + Liquid Clustering | Hidden Partitioning + Partition Evolution nativo | **Cubre ambos casos según motor consumidor** |
| **Riesgo de Vendor Lock-In** | Medio-Bajo (Linux Foundation, optimizaciones Photon) | **Muy Bajo (Apache Software Foundation, multi-vendor)** | **Mínimo (cualquier motor lee el mismo storage)** |
| **Cuándo elegir cada uno** | Ecosistema centrado en Databricks + ML/Streaming | Multi-motor abierto (BigQuery + Snowflake + Trino + Flink) | **Empresas multi-cloud con Databricks + BigQuery/Athena** |

**Decisión arquitectónica:** escribir archivos físicos **Apache Parquet** una única vez y mantener metadatos interoperables **Delta Lake + Iceberg v2** (equivalente a **Delta UniForm** / **Apache XTable**), gobernados por un catálogo federado central (Unity Catalog + Iceberg REST Catalog).

---

## 4. Identidad, Redes y Políticas de Acceso (Zero-Trust)

- **Identidad sin secretos estáticos:**
  - **AWS:** IAM Roles asumidos vía OIDC (`sts:AssumeRoleWithWebIdentity`), política acotada al ARN exacto del bucket y clave KMS.
  - **Azure:** User-Assigned Managed Identity con rol `Storage Blob Data Contributor` en scope del contenedor específico.
  - **GCP:** Workload Identity Federation hacia Service Account dedicado con `roles/storage.objectUser` en el bucket KMS-protegido.
- **Seguridad de red:** VPC Endpoints (AWS S3 Gateway + PrivateLink), Azure Private Endpoints con `public_network_access_enabled = false`, GCP VPC Service Controls + Private Google Access.
- **Matriz RBAC del Catálogo Central:**
  - `data_engineer`: lectura/escritura en `bronze`, `silver`, `gold` + registro de linaje.
  - `bi_analyst`: solo lectura en `gold` (sin acceso a `bronze` ni PII cruda).
  - `auditor`: solo lectura en metadatos, snapshots, linaje y bitácora de auditoría (`audit_access_log`).
  - `external_guest` / roles no autorizados: denegación por defecto (`Deny-by-Default`, registrado en auditoría).

---

## 5. Recuperación ante Desastres (DR) y Continuidad Operativa (BCP)

| Escenario de fallo | RPO | RTO | Estrategia de recuperación |
|---|---|---|---|
| Corrupción lógica / borrado accidental en Silver/Gold | **0 min** | **< 5 min** | **Time Travel** (`RESTORE TABLE ... TO VERSION AS OF N` en Delta / `rollback_to_snapshot` en Iceberg v2) |
| Caída de región en nube primaria (ej. `us-east-1`) | **≤ 15 min** | **≤ 30 min** | Replicación Cross-Region (S3 CRR / Azure GRS / GCS Dual-Region) + re-apuntamiento de External Location |
| Caída total de proveedor cloud primario | **≤ 15 min** | **≤ 60 min** | Failover Activo-Pasivo: el catálogo federado redirige motores de cómputo (BigQuery/Dataproc o Azure Databricks) a las réplicas Gold en nube secundaria |
| Exposición o rotación de credenciales IAM | **0 min** | **< 10 min** | Rotación instantánea de tokens efímeros OIDC / revocación de sesión IAM vía Terraform sin downtime de datos |
