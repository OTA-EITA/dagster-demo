"""Schedules module"""
from dagster import ScheduleDefinition, DefaultScheduleStatus
from dagster_project.jobs.stock_market import stock_jobs

# 各JobにScheduleを設定（毎日UTC 00:00実行、デフォルトON）
stock_schedules = [
    ScheduleDefinition(
        job=job,
        cron_schedule="0 0 * * *",  # 毎日深夜0時
        name=f"{job.name}_schedule",
        default_status=DefaultScheduleStatus.RUNNING
    )
    for job in stock_jobs
]
