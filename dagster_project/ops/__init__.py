"""Ops module"""
from dagster_project.ops.stock_ops import get_stock_prices, upload_to_minio, get_formatted_csv
from dagster_project.ops.polars_ops import transform_stock_data

__all__ = [
    "get_stock_prices",
    "upload_to_minio",
    "get_formatted_csv",
    "transform_stock_data",
]
