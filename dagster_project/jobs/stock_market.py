"""Stock Market Jobs - Dynamic Generation"""
from dagster import job, RunConfig
from dagster_project.ops.stock_ops import get_stock_prices, upload_to_minio, get_formatted_csv, StockConfig
from dagster_project.ops.polars_ops import transform_stock_data

SYMBOLS = ["AAPL", "GOOG", "META", "MSFT", "AMZN"]


def create_stock_job(symbol: str):
    """シンボルごとにJobを動的生成"""
    
    @job(
        name=f"stock_market_{symbol.lower()}",
        config={
            "ops": {
                "get_stock_prices": {
                    "config": {
                        "symbol": symbol,
                        "api_url": "https://query1.finance.yahoo.com/v8/finance/chart/"
                    }
                }
            }
        }
    )
    def stock_job():
        stock_data = get_stock_prices()
        minio_path = upload_to_minio(stock_data)
        transformed_path = transform_stock_data(minio_path)
        get_formatted_csv(transformed_path)
    
    return stock_job


# 各シンボル用のJobを生成
stock_jobs = [create_stock_job(symbol) for symbol in SYMBOLS]
