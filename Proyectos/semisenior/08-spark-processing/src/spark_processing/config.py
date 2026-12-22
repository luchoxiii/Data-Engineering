"""Configuración centralizada endurecida (OWASP A02/A03/A04) para 08-spark-processing."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

def _detect_project_root() -> Path:
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "pyproject.toml").exists():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "pyproject.toml").exists():
        return cwd
    return candidate


PROJECT_ROOT = _detect_project_root()
S3_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
AWS_REGION_RE = re.compile(r"^[a-z]{2}(-[a-z]+)+-\d$")
APP_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{2,63}$")
VALID_PARQUET_CODECS = frozenset({"snappy", "zstd", "gzip"})


@dataclass(frozen=True)
class CloudSparkConfig:
    aws_region: str = "us-east-1"
    s3_data_bucket: str = "demo-spark-processing-08"
    spark_app_name: str = "retail_distributed_spark_benchmark"

    def __post_init__(self) -> None:
        if not AWS_REGION_RE.match(self.aws_region):
            raise ValueError(f"AWS_REGION inválido: '{self.aws_region}'")
        if not S3_BUCKET_RE.match(self.s3_data_bucket):
            raise ValueError(f"S3_DATA_BUCKET inválido: '{self.s3_data_bucket}'")
        if not APP_NAME_RE.match(self.spark_app_name):
            raise ValueError(f"SPARK_APP_NAME inválido: '{self.spark_app_name}'")


@dataclass(frozen=True)
class SparkPipelineConfig:
    execution_engine: str
    dataset_rows: int
    dataset_seed: int
    skew_hot_ratio: float
    num_partitions: int
    salt_buckets: int
    input_data_dir: Path
    output_parquet_dir: Path
    quarantine_dir: Path
    project_root: Path
    cloud: CloudSparkConfig
    parquet_codec: str = "snappy"
    skip_unoptimized: bool = False
    max_input_file_mb: int = 250
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        if self.execution_engine not in {"local", "spark"}:
            raise ValueError(
                f"EXECUTION_ENGINE inválido: '{self.execution_engine}'. Usa 'local' o 'spark'."
            )
        if self.parquet_codec not in VALID_PARQUET_CODECS:
            raise ValueError(
                f"PARQUET_CODEC inválido: '{self.parquet_codec}'. Usa uno de {sorted(VALID_PARQUET_CODECS)}."
            )
        if not (100 <= self.dataset_rows <= 5_000_000):
            raise ValueError("DATASET_ROWS debe estar entre 100 y 5,000,000.")
        if not (0.0 <= self.skew_hot_ratio <= 0.95):
            raise ValueError("SKEW_HOT_RATIO debe estar entre 0.0 y 0.95.")
        if not (2 <= self.num_partitions <= 256):
            raise ValueError("NUM_PARTITIONS debe estar entre 2 y 256.")
        if not (2 <= self.salt_buckets <= 64):
            raise ValueError("SALT_BUCKETS debe estar entre 2 y 64.")
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")


def _resolve(raw: str, base: Path) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base / path).resolve()


def load_config(env_file: Path | None = None) -> SparkPipelineConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    return SparkPipelineConfig(
        execution_engine=os.getenv("EXECUTION_ENGINE", "local").strip().lower(),
        dataset_rows=int(os.getenv("DATASET_ROWS", "12000")),
        dataset_seed=int(os.getenv("DATASET_SEED", "42")),
        skew_hot_ratio=float(os.getenv("SKEW_HOT_RATIO", "0.45")),
        num_partitions=int(os.getenv("NUM_PARTITIONS", "8")),
        salt_buckets=int(os.getenv("SALT_BUCKETS", "8")),
        input_data_dir=_resolve(os.getenv("INPUT_DATA_DIR", "data/generated"), PROJECT_ROOT),
        output_parquet_dir=_resolve(
            os.getenv("OUTPUT_PARQUET_DIR", "data/output_parquet"), PROJECT_ROOT
        ),
        quarantine_dir=_resolve(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        project_root=PROJECT_ROOT,
        cloud=CloudSparkConfig(
            aws_region=os.getenv("AWS_REGION", "us-east-1").strip(),
            s3_data_bucket=os.getenv("S3_DATA_BUCKET", "demo-spark-processing-08").strip(),
            spark_app_name=os.getenv(
                "SPARK_APP_NAME", "retail_distributed_spark_benchmark"
            ).strip(),
        ),
        parquet_codec=os.getenv("PARQUET_CODEC", "snappy").strip().lower(),
        skip_unoptimized=os.getenv("SKIP_UNOPTIMIZED", "false").strip().lower() in {"1", "true", "yes"},
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "250")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
