"""Polars変換Ops"""
import polars as pl
from dagster import op, OpExecutionContext
from io import BytesIO


@op(required_resource_keys={"minio"})
def transform_stock_data(context: OpExecutionContext, minio_path: str) -> str:
    """Polarsでデータ変換"""
    client = context.resources.minio
    bucket_name, object_path = minio_path.split("/", 1)
    symbol = object_path.split("/")[0]
    
    context.log.info(f"Transforming data for {symbol}")
    
    # MinIOからJSON取得
    response = client.client.get_object(bucket_name, f"{symbol}/prices.json")
    data = response.read()
    
    # Polarsで変換
    import json
    stock_data = json.loads(data)
    
    timestamps = stock_data.get("timestamp", [])
    quote = stock_data.get("indicators", {}).get("quote", [{}])[0]
    
    df = pl.DataFrame({
        "timestamp": timestamps,
        "open": quote.get("open", []),
        "high": quote.get("high", []),
        "low": quote.get("low", []),
        "close": quote.get("close", []),
        "volume": quote.get("volume", [])
    })
    
    # 日付カラム追加
    df = df.with_columns([
        pl.from_epoch("timestamp", time_unit="s").alias("date")
    ])
    
    context.log.info(f"Transformed {len(df)} rows")
    
    # CSV保存
    csv_data = df.write_csv()
    csv_bytes = csv_data.encode("utf-8")
    
    output_path = f"{symbol}/formatted_prices/data.csv"
    client.client.put_object(
        bucket_name=bucket_name,
        object_name=output_path,
        data=BytesIO(csv_bytes),
        length=len(csv_bytes),
        content_type="text/csv"
    )
    
    context.log.info(f"Saved CSV to s3://{bucket_name}/{output_path}")
    
    return f"{bucket_name}/{symbol}"
