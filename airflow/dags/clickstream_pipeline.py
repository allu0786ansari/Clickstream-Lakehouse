"""
airflow/dags/clickstream_pipeline.py
──────────────────────────────────────
UPDATED (patch) — added 2 tasks: sync_gold_to_postgres and run_dbt,
closing both the "Gold never synced" and "dbt run is manual" gaps.
run_dbt uses the official dbt-postgres image directly (no custom build
needed) with its entrypoint overridden to a shell so "dbt run && dbt
test" can be chained in one task.
"""
from __future__ import annotations

import glob
import os
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

LAKEHOUSE_NETWORK = "clickstream-lakehouse_lakehouse-net"
BRONZE_VALID_PATH = "/opt/lakehouse-data/bronze/valid"
MAX_STALENESS_SECONDS = 300
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"
SPARK_IMAGE = "clickstream-lakehouse/spark:3.5.1"
DBT_IMAGE = "ghcr.io/dbt-labs/dbt-postgres:1.8.latest"


def latest_commit_age_seconds(delta_table_path: str, now: float | None = None) -> float:
    log_dir = os.path.join(delta_table_path, "_delta_log")
    commit_files = glob.glob(os.path.join(log_dir, "*.json"))
    if not commit_files:
        raise FileNotFoundError(f"No Delta commits found under {log_dir} — has stream_ingest.py ever run?")
    latest_mtime = max(os.path.getmtime(f) for f in commit_files)
    return (now if now is not None else time.time()) - latest_mtime


def assert_bronze_is_fresh(delta_table_path: str, max_staleness_seconds: int, now: float | None = None) -> None:
    age = latest_commit_age_seconds(delta_table_path, now=now)
    if age > max_staleness_seconds:
        raise RuntimeError(
            f"Bronze table at {delta_table_path} hasn't received a new commit in {age:.0f}s "
            f"(threshold {max_staleness_seconds}s) — check whether stream_ingest.py is still running."
        )


def check_bronze_freshness(**_context) -> None:
    assert_bronze_is_fresh(BRONZE_VALID_PATH, MAX_STALENESS_SECONDS)


HOST_PROJECT_DIR = os.environ["HOST_PROJECT_DIR"]
PROJECT_MOUNT = Mount(source=f"{HOST_PROJECT_DIR}/spark_jobs", target="/opt/project/spark_jobs", type="bind")
DATA_MOUNT = Mount(source=f"{HOST_PROJECT_DIR}/data", target="/opt/lakehouse-data", type="bind")
DBT_MOUNT = Mount(source=f"{HOST_PROJECT_DIR}/dbt", target="/usr/app/dbt", type="bind")


def _spark_submit_command(script: str) -> str:
    return (
        f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
        f"--packages {DELTA_PACKAGE} "
        f"--conf spark.jars.ivy=/tmp/.ivy2 "
        f"--conf spark.driver.extraPythonPath=/opt/project "
        f"--conf spark.executor.extraPythonPath=/opt/project "
        f"/opt/project/spark_jobs/{script} available_now"
    )


default_args = {
    "owner": "clickstream-lakehouse",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=5),
}

with DAG(
    dag_id="clickstream_silver_gold_pipeline",
    description="Bronze->Silver->Gold->Postgres(Silver+Gold)->dbt, gated on Bronze freshness",
    schedule=timedelta(minutes=2),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["clickstream-lakehouse"],
) as dag:

    freshness_gate = PythonOperator(
        task_id="check_bronze_freshness",
        python_callable=check_bronze_freshness,
    )

    run_bronze_to_silver = DockerOperator(
        task_id="run_bronze_to_silver",
        image=SPARK_IMAGE,
        command=_spark_submit_command("bronze_to_silver.py"),
        network_mode=LAKEHOUSE_NETWORK,
        mounts=[PROJECT_MOUNT, DATA_MOUNT],
        environment={"PYTHONPATH": "/opt/project"},
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
    )

    run_silver_to_gold = DockerOperator(
        task_id="run_silver_to_gold",
        image=SPARK_IMAGE,
        command=_spark_submit_command("silver_to_gold.py"),
        network_mode=LAKEHOUSE_NETWORK,
        mounts=[PROJECT_MOUNT, DATA_MOUNT],
        environment={"PYTHONPATH": "/opt/project"},
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
    )

    sync_silver_to_postgres = DockerOperator(
        task_id="sync_silver_to_postgres",
        image=SPARK_IMAGE,
        command=_spark_submit_command("sync_silver_to_postgres.py"),
        network_mode=LAKEHOUSE_NETWORK,
        mounts=[PROJECT_MOUNT, DATA_MOUNT],
        environment={"PYTHONPATH": "/opt/project"},
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
    )

    # NEW — closes the "Gold never synced" gap.
    sync_gold_to_postgres = DockerOperator(
        task_id="sync_gold_to_postgres",
        image=SPARK_IMAGE,
        command=_spark_submit_command("sync_gold_to_postgres.py"),
        network_mode=LAKEHOUSE_NETWORK,
        mounts=[PROJECT_MOUNT, DATA_MOUNT],
        environment={"PYTHONPATH": "/opt/project"},
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
    )

    # NEW — closes the "dbt run is manual" gap.
    run_dbt = DockerOperator(
        task_id="run_dbt",
        image=DBT_IMAGE,
        entrypoint=["sh", "-c"],
        command=[
            "dbt run --profiles-dir /usr/app/dbt --project-dir /usr/app/dbt && "
            "dbt test --profiles-dir /usr/app/dbt --project-dir /usr/app/dbt"
        ],
        network_mode=LAKEHOUSE_NETWORK,
        mounts=[DBT_MOUNT],
        environment={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_USER": os.environ.get("POSTGRES_USER", "lakehouse"),
            "POSTGRES_PASSWORD": os.environ.get("POSTGRES_PASSWORD", "lakehouse"),
            "POSTGRES_DB": os.environ.get("POSTGRES_DB", "warehouse"),
        },
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
    )

    freshness_gate >> run_bronze_to_silver >> run_silver_to_gold
    run_silver_to_gold >> sync_silver_to_postgres >> sync_gold_to_postgres >> run_dbt