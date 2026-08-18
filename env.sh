# Source this before running anything: `source env.sh`
# Every value here exists because of a specific failure mode on this machine.
export NAVLAKE_HOME="$( cd "$( dirname "${BASH_SOURCE[0]:-$0}" )" && pwd )"
export VENV="$NAVLAKE_HOME/.venv"

# Java 21. Spark 4.x needs 17+; the system default here is Corretto 11.
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home

# Spark launches its Python workers via PYSPARK_PYTHON, which defaults to
# whatever `python3` resolves to -- on this machine that is 3.14, which no part
# of the data stack supports yet. Without these two the driver runs 3.12 and the
# workers run 3.14 and every job dies with PYTHON_VERSION_MISMATCH.
export PYSPARK_PYTHON="$VENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VENV/bin/python"

# Spark binds its driver to the resolved hostname by default, which fails on a
# laptop whose hostname does not resolve. Loopback is correct for local mode.
export SPARK_LOCAL_IP=127.0.0.1

export NAVLAKE_ENV="${NAVLAKE_ENV:-local}"
export PATH="$VENV/bin:$PATH"
export PYTHONPATH="$NAVLAKE_HOME:$PYTHONPATH"

# Airflow, when run locally, keeps its state inside the project.
export AIRFLOW_HOME="$NAVLAKE_HOME/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$NAVLAKE_HOME/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Warehouse coordinates. The dbt profile reads these directly, so they must be
# exported even though config/settings.py has its own defaults.
export DUCKDB_PATH="${DUCKDB_PATH:-$NAVLAKE_HOME/lake/navlake.duckdb}"
export BQ_DATASET_RAW="${BQ_DATASET_RAW:-navlake_raw}"
export BQ_DATASET_ANALYTICS="${BQ_DATASET_ANALYTICS:-navlake_analytics}"
export BQ_LOCATION="${BQ_LOCATION:-asia-south1}"
export DBT_PROFILES_DIR="$NAVLAKE_HOME/dbt"
