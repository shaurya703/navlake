"""Register the curated Parquet tables in the warehouse.

This is the seam between the lake and the warehouse, and it is deliberately
thin. dbt should never know a file path -- it reads *sources*, and this job is
what makes those sources exist. Keeping the knowledge here means the dbt project
is identical whether it runs on DuckDB or BigQuery.

    local : DuckDB views over the Parquet files (zero copy, instant)
    gcp   : BigQuery external tables over the same Parquet in GCS

External tables rather than a load job is a deliberate cost choice: BigQuery
charges for storage on loaded data, and the curated Parquet already lives in
GCS. dbt then materialises only the modelled tables, which is where the query
performance actually matters.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.settings import settings  # noqa: E402

CURATED_TABLES = ["fact_nav", "dim_scheme", "scheme_universe"]


def load_duckdb() -> dict:
    import duckdb

    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.duckdb_path))
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {settings.bq_dataset_raw}")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {settings.bq_dataset_analytics}")

    out = {}
    for table in CURATED_TABLES:
        path = Path(settings.curated_uri(table))
        # hive_partitioning recovers nav_year from the directory names so the
        # partition column is a real column again, exactly as in BigQuery.
        con.execute(f"""
            CREATE OR REPLACE VIEW {settings.bq_dataset_raw}.{table} AS
            SELECT * FROM read_parquet('{path}/**/*.parquet', hive_partitioning = true)
        """)
        out[table] = con.execute(
            f"SELECT count(*) FROM {settings.bq_dataset_raw}.{table}"
        ).fetchone()[0]

    con.close()
    return out


def load_bigquery() -> dict:
    from google.cloud import bigquery

    client = bigquery.Client(project=settings.gcp_project)
    out = {}
    for table in CURATED_TABLES:
        table_id = f"{settings.gcp_project}.{settings.bq_dataset_raw}.{table}"
        ext = bigquery.ExternalConfig("PARQUET")
        ext.source_uris = [f"{settings.curated_uri(table)}/*.parquet"]
        # Let BigQuery recover nav_year from the gs:// path layout.
        ext.hive_partitioning = bigquery.HivePartitioningOptions()
        ext.hive_partitioning.mode = "AUTO"
        ext.hive_partitioning.source_uri_prefix = settings.curated_uri(table)

        tbl = bigquery.Table(table_id)
        tbl.external_data_configuration = ext
        client.delete_table(table_id, not_found_ok=True)
        client.create_table(tbl)

        rows = client.query(f"SELECT count(*) AS n FROM `{table_id}`").result()
        out[table] = list(rows)[0]["n"]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics-out", default=None)
    args = parser.parse_args()

    if settings.is_gcp:
        if not settings.gcp_project or not settings.gcs_bucket:
            print("FATAL: NAVLAKE_ENV=gcp requires GCP_PROJECT and GCS_BUCKET",
                  file=sys.stderr)
            return 2
        counts = load_bigquery()
    else:
        counts = load_duckdb()

    counts["target"] = "bigquery" if settings.is_gcp else "duckdb"
    print(json.dumps(counts, indent=2))
    if args.metrics_out:
        Path(args.metrics_out).write_text(json.dumps(counts, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
