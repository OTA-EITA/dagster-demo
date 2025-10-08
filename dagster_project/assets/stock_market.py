import json
from io import BytesIO

import requests
from dagster import AssetExecutionContext, Config, asset
from minio import Minio


class StockMarketConfig(Config):
    symbol: str
    api_url: str
    api_headers: dict


BUCKET_NAME = "stock-market"


def get_minio_client(endpoint: str, access_key: str, secret_key: str) -> Minio:
    return Minio(
        endpoint=endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False,
    )


@asset
def stock_prices(context: AssetExecutionContext, config: StockMarketConfig) -> dict:
    url = f"{config.api_url}{config.symbol}?metrics=high?&interval=1d&range=1y"
    response = requests.get(url, headers=config.api_headers)
    data = response.json()["chart"]["result"][0]
    context.log.info(f"Retrieved stock prices for {config.symbol}")
    return data


@asset
def store_stock_prices(
    context: AssetExecutionContext, config: StockMarketConfig, stock_prices: dict
) -> str:
    minio_config = context.resources.minio
    client = get_minio_client(
        endpoint=minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
    )

    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)

    symbol = stock_prices["meta"]["symbol"]
    data = json.dumps(stock_prices, ensure_ascii=False).encode("utf8")
    client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=f"{symbol}/prices.json",
        data=BytesIO(data),
        length=len(data),
    )

    path = f"{BUCKET_NAME}/{symbol}"
    context.log.info(f"Stored stock prices to MinIO: {path}")
    return path


stock_market_assets = [stock_prices, store_stock_prices]
