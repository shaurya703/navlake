#!/bin/bash
set -x
V=~/Desktop/prjcts/navlake/.venv/bin
$V/pip install "pyspark==4.0.1" duckdb pandas pyarrow requests
$V/pip install "dbt-core==1.10.13" "dbt-duckdb==1.9.6" "dbt-bigquery==1.10.3"
AF=3.1.3
PY=3.12
$V/pip install "apache-airflow==${AF}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AF}/constraints-${PY}.txt"
$V/pip install "google-cloud-bigquery" "google-cloud-storage"
echo "INSTALL_DONE"
