"""Daily NAV pipeline: ingest -> transform -> load -> model -> test.

Orchestration decisions worth defending in this DAG:

* **The quality gate is a task, not a comment.** ``check_transform_quality``
  reads the Spark job's own metrics and fails the run when the reject rate
  jumps. A pipeline that loads bad data successfully is worse than one that
  fails, because nobody finds out for a month.

* **dbt test is a separate task from dbt run.** If the models build but the
  tests fail, the run goes red while the tables still exist for inspection.
  Collapsing them into one ``dbt build`` would lose that distinction.

* **catchup is off.** The source API serves only current NAV history; it cannot
  answer "what did this look like on 3 March". Backfilling would silently write
  today's data into an old partition and it would look like it had worked.

* **Tasks shell out to the same scripts a human runs.** Nothing here is
  Airflow-only, so the whole pipeline can be debugged without a scheduler.
"""
from __future__ import annotations

import json
import os
import pendulum
from pathlib import Path

from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = Path(__file__).resolve().parent.parent
VENV_PY = PROJECT_DIR / ".venv" / "bin" / "python"
DBT = PROJECT_DIR / ".venv" / "bin" / "dbt"
METRICS_DIR = PROJECT_DIR / ".airflow" / "metrics"

# Anything above this is not a bad day upstream, it is a broken parser.
MAX_REJECT_RATE_PCT = 2.0
# Cap on payloads fetched per run. A daily run needs a handful; a cold start
# needs several runs. Bounding it means a bad scheme list cannot turn one run
# into 37,000 requests against a volunteer-run API.
MAX_NEW_PER_RUN = int(os.getenv("NAVLAKE_MAX_NEW", "500"))
MIN_EXPECTED_SCHEMES = 1000

# Every task needs the same interpreter pinning that env.sh sets up, because
# the scheduler's environment is not the developer's shell.
COMMON_ENV = {
    "JAVA_HOME": os.getenv("JAVA_HOME", ""),
    "PYSPARK_PYTHON": str(VENV_PY),
    "PYSPARK_DRIVER_PYTHON": str(VENV_PY),
    "SPARK_LOCAL_IP": "127.0.0.1",
    "NAVLAKE_ENV": os.getenv("NAVLAKE_ENV", "local"),
    "DUCKDB_PATH": os.getenv("DUCKDB_PATH", str(PROJECT_DIR / "lake" / "navlake.duckdb")),
    "BQ_DATASET_RAW": os.getenv("BQ_DATASET_RAW", "navlake_raw"),
    "BQ_DATASET_ANALYTICS": os.getenv("BQ_DATASET_ANALYTICS", "navlake_analytics"),
    "BQ_LOCATION": os.getenv("BQ_LOCATION", "asia-south1"),
    "GCP_PROJECT": os.getenv("GCP_PROJECT", ""),
    "GCS_BUCKET": os.getenv("GCS_BUCKET", ""),
    "PYTHONPATH": str(PROJECT_DIR),
    "DBT_PROFILES_DIR": str(PROJECT_DIR / "dbt"),
}


@dag(
    dag_id="navlake_daily",
    description="Ingest AMFI NAV history, model Direct-vs-Regular plan drag.",
    schedule="0 3 * * *",          # 03:00 UTC ~ 08:30 IST, after AMFI publishes.
    start_date=pendulum.datetime(2026, 8, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,             # Spark on a laptop; one run at a time.
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["navlake", "spark", "dbt"],
)
def navlake_daily():

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    ds = "{{ ds }}"

    ingest = BashOperator(
        task_id="ingest_nav",
        bash_command=(
            f"{VENV_PY} {PROJECT_DIR}/jobs/ingest_nav.py "
            f"--ingest-date {ds} "
            f"--seed-from-previous "
            f"--max-new {MAX_NEW_PER_RUN} "
            f"--metrics-out {METRICS_DIR}/ingest_{ds}.json"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            f"{VENV_PY} {PROJECT_DIR}/jobs/spark_transform.py "
            f"--ingest-date {ds} "
            f"--metrics-out {METRICS_DIR}/transform_{ds}.json"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    @task(task_id="check_transform_quality")
    def check_transform_quality(ds: str = None) -> dict:
        """Fail the run when the shape of the data changes, not just when a job errors.

        A parser that silently starts rejecting 40% of rows exits 0 and writes a
        smaller table. Only comparing against expectations catches that.
        """
        metrics_path = METRICS_DIR / f"transform_{ds}.json"
        metrics = json.loads(metrics_path.read_text())

        problems = []
        if metrics["reject_rate_pct"] > MAX_REJECT_RATE_PCT:
            problems.append(
                f"reject rate {metrics['reject_rate_pct']}% exceeds "
                f"{MAX_REJECT_RATE_PCT}% -- the NAV date or number format "
                f"upstream has probably changed"
            )
        if metrics["schemes"] < MIN_EXPECTED_SCHEMES:
            problems.append(
                f"only {metrics['schemes']} schemes, expected at least "
                f"{MIN_EXPECTED_SCHEMES} -- the ingest was likely truncated"
            )
        if metrics["observations_written"] == 0:
            problems.append("no observations written")

        if problems:
            raise ValueError("Transform quality gate failed: " + "; ".join(problems))

        print(json.dumps(metrics, indent=2))
        return metrics

    load = BashOperator(
        task_id="load_warehouse",
        bash_command=(
            f"{VENV_PY} {PROJECT_DIR}/jobs/load_warehouse.py "
            f"--metrics-out {METRICS_DIR}/load_{ds}.json"
        ),
        env=COMMON_ENV,
        append_env=True,
    )

    dbt_target = "gcp" if os.getenv("NAVLAKE_ENV") == "gcp" else "local"

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {PROJECT_DIR}/dbt && {DBT} run --target {dbt_target}",
        env=COMMON_ENV,
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {PROJECT_DIR}/dbt && {DBT} test --target {dbt_target}",
        env=COMMON_ENV,
        append_env=True,
    )

    ingest >> transform >> check_transform_quality() >> load >> dbt_run >> dbt_test


navlake_daily()
