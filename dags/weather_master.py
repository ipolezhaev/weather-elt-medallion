import os
from datetime import datetime
from pathlib import Path
from airflow.decorators import dag
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import ClickhouseUserPasswordProfileMapping

# 1. Пути
DBT_PROJECT_PATH = Path("/usr/local/airflow/dbt/weather_data")
DBT_EXECUTABLE_PATH = Path("/usr/local/airflow/.local/bin/dbt")

# 2. Безопасное получение переменных (если None — берем дефолт)
def get_env(key, default):
    val = os.getenv(key)
    return str(val) if val is not None else str(default)

# 3. Конфиг профиля
profile_config = ProfileConfig(
    profile_name="weather_project",
    target_name="dev",
    profile_mapping=ClickhouseUserPasswordProfileMapping(
        conn_id="clickhouse_conn", 
        profile_args={
            "user": get_env("CH_USER", "admin"),
            "password": get_env("CH_PASS", "password"),
            "host": "clickhouse",
            "port": 9000, # ИСПОЛЬЗУЕМ 9000 ДЛЯ NATIVE ПОДКЛЮЧЕНИЯ
            "schema": "weather_analytics" 
        },
    )
)

@dag(
    start_date=datetime(2024, 4, 29),
    schedule="@hourly",
    catchup=False,
    tags=["final_project"],
)
def weather_analytics_pipeline():
    
    # Готовим переменные для dbt
    dbt_env = {
        "S3_KEY": get_env("S3_KEY", "admin"),
        "S3_SECRET": get_env("S3_SECRET", "password"),
        "S3_ENDPOINT_INTERNAL": get_env("S3_ENDPOINT_INTERNAL", "http://minio:9005"),
        "S3_BUCKET": get_env("S3_BUCKET", "weather-data")
    }

    transform_data = DbtTaskGroup(
        group_id="dbt_transformation",
        project_config=ProjectConfig(
            DBT_PROJECT_PATH,
            env_vars=dbt_env
        ),
        profile_config=profile_config,
        execution_config=ExecutionConfig(dbt_executable_path=str(DBT_EXECUTABLE_PATH)),
        operator_args={"install_deps": True},
    )

weather_analytics_pipeline()

