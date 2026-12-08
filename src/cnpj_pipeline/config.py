"""Environment-driven configuration for the CNPJ pipeline."""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from urllib.parse import quote

VERSION = "0.1.0"

DATASETS: tuple[str, ...] = ("empresas", "socios", "estabelecimentos")
DATASET_FILENAMES: dict[str, str] = {
    "empresas": "Empresas{p}.zip",
    "socios": "Socios{p}.zip",
    "estabelecimentos": "Estabelecimentos{p}.zip",
}

DEFAULT_BASE_URL = "https://dadosabertos.rfb.gov.br/CNPJ"
VALID_SOURCE_MODES = {"remote", "mirror", "local"}


class ConfigError(ValueError):
    """Raised when configuration is invalid."""


def _load_dotenv(path: Path) -> None:
    """Load a small .env file without adding an external dependency.

    Existing environment variables always win, which is the standard behaviour
    for tools such as Docker Compose.
    """

    if not path.is_file():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    if value is None or value == "":
        return default
    return value


def _env_bool(name: str, default: bool) -> bool:
    value = _env(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_float(name: str, default: float) -> float:
    value = _env(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {value!r}") from exc


def _env_int(name: str, default: int) -> int:
    value = _env(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {value!r}") from exc


def parse_partitions(value: str) -> tuple[int, ...]:
    """Parse ``0``, ``0,1,2`` or ``all`` into a tuple of partitions."""

    value = value.strip().lower()
    if value == "all":
        return tuple(range(10))
    if not value:
        raise ConfigError("PARTITIONS cannot be empty")

    partitions: list[int] = []
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            partition = int(item)
        except ValueError as exc:
            raise ConfigError(f"Invalid partition {item!r}") from exc
        if partition < 0 or partition > 9:
            raise ConfigError(f"Partition must be between 0 and 9, got {partition}")
        if partition not in partitions:
            partitions.append(partition)

    if not partitions:
        raise ConfigError("PARTITIONS must contain at least one partition")
    return tuple(partitions)


def _build_dsn() -> str:
    database_url = _env("DATABASE_URL")
    if database_url:
        return database_url
    host = _env("PGHOST", "localhost")
    port = _env("PGPORT", "5432")
    database = _env("PGDATABASE", "cnpj")
    user = _env("PGUSER", "cnpj")
    password = _env("PGPASSWORD", "cnpj")
    return (
        f"postgresql://{quote(user or '', safe='')}:{quote(password or '', safe='')}"
        f"@{host}:{port}/{quote(database or '', safe='')}"
    )


@dataclass(frozen=True)
class Settings:
    """Immutable runtime configuration."""

    data_dir: Path
    source_mode: str
    base_url: str
    mirror_urls: tuple[str, ...]
    mirror_user: str | None
    mirror_password: str | None
    source_dir: Path
    partitions: tuple[int, ...]
    force_download: bool
    http_timeout: float
    duckdb_memory_limit: str
    duckdb_threads: int
    duckdb_temp_dir: Path
    reject_ratio_limit: float
    log_format: str
    pg_dsn: str
    run_id: str
    version: str = VERSION

    # ------------------------------------------------------------------
    # Constructors
    # ------------------------------------------------------------------
    @classmethod
    def from_env(
        cls,
        *,
        env_file: str | Path | None = ".env",
        data_dir: str | Path | None = None,
        source_mode: str | None = None,
        source_dir: str | Path | None = None,
        partitions: str | tuple[int, ...] | None = None,
        force_download: bool | None = None,
        pg_dsn: str | None = None,
        run_id: str | None = None,
    ) -> Settings:
        if env_file is not None:
            _load_dotenv(Path(env_file))

        resolved_data_dir = Path(data_dir or _env("DATA_DIR", "./data")).expanduser().resolve()

        resolved_source_mode = (source_mode or _env("SOURCE_MODE", "remote") or "remote").lower()
        if resolved_source_mode not in VALID_SOURCE_MODES:
            raise ConfigError(
                f"SOURCE_MODE must be one of {sorted(VALID_SOURCE_MODES)}, "
                f"got {resolved_source_mode!r}"
            )

        mirror_urls = tuple(
            item.strip().rstrip("/")
            for item in (_env("CNPJ_MIRROR_URLS", "") or "").split(",")
            if item.strip()
        )
        if resolved_source_mode == "mirror" and not mirror_urls:
            raise ConfigError("SOURCE_MODE=mirror requires CNPJ_MIRROR_URLS")

        if partitions is None:
            partitions_value = _env("PARTITIONS", "0") or "0"
            resolved_partitions = parse_partitions(partitions_value)
        elif isinstance(partitions, str):
            resolved_partitions = parse_partitions(partitions)
        else:
            resolved_partitions = tuple(partitions)
            if not resolved_partitions:
                raise ConfigError("At least one partition is required")

        resolved_temp_dir = Path(
            _env("DUCKDB_TEMP_DIR", str(resolved_data_dir / "_duckdb_tmp"))
        ).expanduser()
        if not resolved_temp_dir.is_absolute():
            resolved_temp_dir = (Path.cwd() / resolved_temp_dir).resolve()

        resolved_http_timeout = _env_float("HTTP_TIMEOUT", 120.0)
        resolved_duckdb_threads = _env_int("DUCKDB_THREADS", 4)
        resolved_reject_ratio = _env_float("REJECT_RATIO_LIMIT", 0.01)
        resolved_log_format = (_env("LOG_FORMAT", "json") or "json").lower()
        if resolved_http_timeout <= 0:
            raise ConfigError("HTTP_TIMEOUT must be positive")
        if resolved_duckdb_threads < 1:
            raise ConfigError("DUCKDB_THREADS must be at least 1")
        if not 0 <= resolved_reject_ratio <= 1:
            raise ConfigError("REJECT_RATIO_LIMIT must be between 0 and 1")
        if resolved_log_format not in {"json", "text"}:
            raise ConfigError("LOG_FORMAT must be 'json' or 'text'")

        return cls(
            data_dir=resolved_data_dir,
            source_mode=resolved_source_mode,
            base_url=(_env("CNPJ_BASE_URL", DEFAULT_BASE_URL) or DEFAULT_BASE_URL).rstrip("/"),
            mirror_urls=mirror_urls,
            mirror_user=_env("CNPJ_MIRROR_USER"),
            mirror_password=_env("CNPJ_MIRROR_PASSWORD"),
            source_dir=Path(source_dir or _env("SOURCE_DIR", "./data/incoming"))
            .expanduser()
            .resolve(),
            partitions=resolved_partitions,
            force_download=(
                force_download if force_download is not None else _env_bool("FORCE_DOWNLOAD", False)
            ),
            http_timeout=resolved_http_timeout,
            duckdb_memory_limit=_env("DUCKDB_MEMORY_LIMIT", "2GB") or "2GB",
            duckdb_threads=resolved_duckdb_threads,
            duckdb_temp_dir=resolved_temp_dir,
            reject_ratio_limit=resolved_reject_ratio,
            log_format=resolved_log_format,
            pg_dsn=pg_dsn or _build_dsn(),
            run_id=run_id or uuid.uuid4().hex,
        )

    def with_partitions(self, partitions: tuple[int, ...]) -> Settings:
        return replace(self, partitions=partitions)

    # ------------------------------------------------------------------
    # Paths
    # ------------------------------------------------------------------
    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def logs_dir(self) -> Path:
        return self.data_dir / "_logs"

    @property
    def run_logs_dir(self) -> Path:
        return self.logs_dir / self.run_id

    def bronze_dataset_dir(self, dataset: str, partition: int) -> Path:
        return self.bronze_dir / dataset / f"partition={partition}"

    def bronze_zip_path(self, dataset: str, partition: int) -> Path:
        return (
            self.bronze_dataset_dir(dataset, partition)
            / "source"
            / DATASET_FILENAMES[dataset].format(p=partition)
        )

    def bronze_csv_path(self, dataset: str, partition: int) -> Path:
        return self.bronze_dataset_dir(dataset, partition) / "extracted" / f"{dataset}.csv"

    def bronze_manifest_path(self, dataset: str, partition: int) -> Path:
        return self.bronze_dataset_dir(dataset, partition) / "manifest.json"

    def silver_dataset_dir(self, dataset: str, partition: int) -> Path:
        return self.silver_dir / dataset / f"partition={partition}"

    def silver_parquet_path(self, dataset: str, partition: int) -> Path:
        return self.silver_dataset_dir(dataset, partition) / f"{dataset}.parquet"

    def silver_rejected_path(self, dataset: str, partition: int) -> Path:
        return (
            self.silver_dir
            / "_rejected"
            / dataset
            / f"partition={partition}"
            / f"{dataset}_rejected.parquet"
        )

    def quality_report_path(self, partition: int) -> Path:
        return self.silver_dir / "_quality" / f"partition={partition}" / "report.json"

    def gold_partition_dir(self, partition: int) -> Path:
        return self.gold_dir / f"partition={partition}"

    def gold_parquet_path(self, partition: int) -> Path:
        return self.gold_partition_dir(partition) / "empresa_socios.parquet"

    def gold_orphans_path(self, partition: int) -> Path:
        return self.gold_partition_dir(partition) / "empresa_socios_orphans.parquet"

    def gold_csv_path(self, partition: int) -> Path:
        return self.gold_partition_dir(partition) / "empresa_socios.csv"

    def gold_summary_path(self, partition: int) -> Path:
        return self.gold_partition_dir(partition) / "summary.json"

    def ensure_directories(self) -> None:
        for path in (
            self.data_dir,
            self.bronze_dir,
            self.silver_dir,
            self.gold_dir,
            self.logs_dir,
            self.duckdb_temp_dir,
            self.source_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)
