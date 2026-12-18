from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from cosmos import DbtTaskGroup, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from docker.types import Mount

PROJECT_PATH = Path("/opt/project")
DBT_PROJECT_PATH = PROJECT_PATH / "dbt"
SPARK_IMAGE = "brasileirao-spark:3.5.9-delta3.3.3"

profile_config = ProfileConfig(
    profile_name="brasileirao_lakehouse",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="brasileirao_postgres",
        profile_args={"schema": "gold", "threads": 4},
    ),
)

def spark_task(task_id: str, script: str) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            script,
            "{{ ds }}",
        ],
        docker_url="unix:///var/run/docker.sock",
        network_mode=os.environ["COMPOSE_NETWORK"],
        working_dir="/workspace",
        mounts=[
            Mount(
                source=os.environ["PROJECT_HOST_PATH"],
                target="/workspace",
                type="bind",
            )
        ],
        private_environment={
            **{
                key: value
                for key, value in os.environ.items()
                if key.startswith(("S3_", "AWS_", "POSTGRES_"))
            },
            "S3_ENDPOINT": "http://garage:3900",
            "S3_REGION": "garage",
            "AWS_REGION": "garage",
            "AWS_DEFAULT_REGION": "garage",
            "POSTGRES_HOST": "postgres",
            "POSTGRES_INTERNAL_PORT": "5432",
        },
        mount_tmp_dir=False,
        auto_remove="success",
        tty=False,
    )

@dag(
    dag_id="brasileirao_lakehouse",
    description="Bronze -> Silver Delta -> Postgres -> Gold dbt",
    start_date=datetime(2026,12,17),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "ota",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["brasileirao", "lakehouse", "dbt", "spark"],
)
def brasileirao_lakehouse():
    bronze = BashOperator(
        task_id="bronze_ingestao",
        bash_command=(
            f"cd /opt/project && "
            f"python src/ingestion/download_bronze.py {{ ds }}"
        ),
    )

    silver = spark_task(
        task_id="silver_delta",
        script="src/silver/build_silver.py",
    )

    carga_postgres = spark_task(
        task_id="silver_para_postgres",
        script="src/gold/load_silver_to_postgres.py",
    )

    gold = DbtTaskGroup(
        group_id="gold_dbt",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        operator_args={"install_deps": False},
    )

    bronze >> silver >> carga_postgres >> gold

brasileirao_lakehouse()