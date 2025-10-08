"""Dagster Application Definitions"""
from dagster import Definitions
from dagster_project.assets.stock_market import stock_market_assets
from dagster_project.resources.minio_client import minio_client
from dagster_project.jobs.stock_market import stock_jobs
from dagster_project.schedules import stock_schedules

resources = {
    "minio": minio_client.configured({
        "endpoint": "minio:9000",
        "access_key": "minio",
        "secret_key": "minio123",
        "secure": False
    })
}

defs = Definitions(
    assets=stock_market_assets,
    jobs=stock_jobs,
    schedules=stock_schedules,
    resources=resources,
)
