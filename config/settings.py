"""Environment-driven configuration.

One switch, ``NAVLAKE_ENV``, decides whether the pipeline runs against local
disk + DuckDB (the fast dev loop) or GCS + BigQuery (the real target). Every
path in the project is derived from here so that no job hard-codes a location.

    NAVLAKE_ENV=local   lake/ on disk,      warehouse = DuckDB file
    NAVLAKE_ENV=gcp     gs://<bucket>/,     warehouse = BigQuery
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Settings:
    env: str
    gcp_project: str | None
    gcs_bucket: str | None
    bq_dataset_raw: str
    bq_dataset_analytics: str
    bq_location: str
    local_lake: Path
    duckdb_path: Path
    # Source API. mfapi.in is a free AMFI mirror; be polite with it.
    api_base: str
    api_max_workers: int

    @property
    def is_gcp(self) -> bool:
        return self.env == "gcp"

    def raw_uri(self, ingest_date: str) -> str:
        """Where a day's raw payloads land. Partitioned by ingest date so a
        re-run is idempotent and a bad day can be dropped in isolation."""
        if self.is_gcp:
            return f"gs://{self.gcs_bucket}/raw/nav/ingest_date={ingest_date}"
        return str(self.local_lake / "raw" / "nav" / f"ingest_date={ingest_date}")

    def scheme_list_uri(self, ingest_date: str) -> str:
        if self.is_gcp:
            return f"gs://{self.gcs_bucket}/raw/schemes/ingest_date={ingest_date}"
        return str(self.local_lake / "raw" / "schemes" / f"ingest_date={ingest_date}")

    def curated_uri(self, table: str) -> str:
        if self.is_gcp:
            return f"gs://{self.gcs_bucket}/curated/{table}"
        return str(self.local_lake / "curated" / table)


def load_settings() -> Settings:
    env = os.getenv("NAVLAKE_ENV", "local").lower()
    return Settings(
        env=env,
        gcp_project=os.getenv("GCP_PROJECT"),
        gcs_bucket=os.getenv("GCS_BUCKET"),
        bq_dataset_raw=os.getenv("BQ_DATASET_RAW", "navlake_raw"),
        bq_dataset_analytics=os.getenv("BQ_DATASET_ANALYTICS", "navlake_analytics"),
        bq_location=os.getenv("BQ_LOCATION", "asia-south1"),
        local_lake=Path(os.getenv("NAVLAKE_LOCAL_LAKE", PROJECT_ROOT / "lake")),
        duckdb_path=Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "lake" / "navlake.duckdb")),
        api_base=os.getenv("MFAPI_BASE", "https://api.mfapi.in"),
        api_max_workers=int(os.getenv("MFAPI_MAX_WORKERS", "8")),
    )


settings = load_settings()
