"""Stock Market Ops"""
import requests
import time
from dagster import op, OpExecutionContext, Config


class StockConfig(Config):
    symbol: str = "AAPL"
    api_url: str = "https://query1.finance.yahoo.com/v8/finance/chart/"


@op(required_resource_keys={"minio"})
def get_stock_prices(context: OpExecutionContext, config: StockConfig) -> dict:
    """株価データをAPIから取得"""
    url = f"{config.api_url}{config.symbol}?interval=1d&range=1y"
    
    context.log.info(f"Fetching stock prices for {config.symbol}")
    
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
    }
    
    max_retries = 3
    for attempt in range(max_retries):
        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()
            
            data = response.json()["chart"]["result"][0]
            context.log.info(f"Retrieved data for {config.symbol}")
            return data
            
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                if attempt < max_retries - 1:
                    wait_time = (attempt + 1) * 60
                    context.log.warning(f"Rate limited. Waiting {wait_time}s before retry...")
                    time.sleep(wait_time)
                else:
                    raise
            else:
                raise


@op(required_resource_keys={"minio"})
def upload_to_minio(context: OpExecutionContext, stock_data: dict) -> str:
    """株価データをMinIOにアップロード"""
    client = context.resources.minio
    bucket_name = "stock-market"
    
    symbol = stock_data["meta"]["symbol"]
    
    client.ensure_bucket_exists(bucket_name)
    
    object_name = f"{symbol}/prices.json"
    client.put_json_object(bucket_name, object_name, stock_data)
    
    context.log.info(f"Uploaded to s3://{bucket_name}/{symbol}")
    
    return f"stock-market/{symbol}"


@op(required_resource_keys={"minio"})
def get_formatted_csv(context: OpExecutionContext, path: str) -> str:
    """変換後のCSVパスを取得"""
    client = context.resources.minio
    bucket_name = "stock-market"
    symbol = path.split("/")[1]
    prefix = f"{symbol}/formatted_prices/"
    
    csv_path = client.get_csv_object_path(bucket_name, prefix)
    context.log.info(f"CSV path: {csv_path}")
    
    return csv_path
