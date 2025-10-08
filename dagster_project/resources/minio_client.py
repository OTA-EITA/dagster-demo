"""MinIO接続リソース"""
from minio import Minio
from minio.error import S3Error
from dagster import resource, InitResourceContext, get_dagster_logger
from io import BytesIO
import json
from typing import Any


class MinIOClient:
    """MinIO操作用クライアント"""
    
    def __init__(self, endpoint: str, access_key: str, secret_key: str, secure: bool = False):
        self.client = Minio(
            endpoint=endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure
        )
        self.logger = get_dagster_logger()
    
    def ensure_bucket_exists(self, bucket_name: str) -> None:
        """バケットの存在確認・作成"""
        try:
            if not self.client.bucket_exists(bucket_name):
                self.client.make_bucket(bucket_name)
                self.logger.info(f"Created bucket: {bucket_name}")
            else:
                self.logger.info(f"Bucket already exists: {bucket_name}")
        except S3Error as e:
            self.logger.error(f"Error managing bucket {bucket_name}: {e}")
            raise
    
    def put_json_object(self, bucket_name: str, object_name: str, data: Any) -> str:
        """JSONデータをオブジェクトとして保存"""
        try:
            json_data = json.dumps(data, ensure_ascii=False).encode('utf-8')
            result = self.client.put_object(
                bucket_name=bucket_name,
                object_name=object_name,
                data=BytesIO(json_data),
                length=len(json_data),
                content_type='application/json'
            )
            self.logger.info(f"Uploaded object: {bucket_name}/{object_name}")
            return f"{bucket_name}/{object_name}"
        except S3Error as e:
            self.logger.error(f"Error uploading object {object_name}: {e}")
            raise
    
    def list_objects_with_prefix(self, bucket_name: str, prefix: str) -> list:
        """指定プレフィックスでオブジェクト一覧を取得"""
        try:
            objects = list(self.client.list_objects(bucket_name, prefix=prefix, recursive=True))
            return [obj.object_name for obj in objects]
        except S3Error as e:
            self.logger.error(f"Error listing objects with prefix {prefix}: {e}")
            raise
    
    def get_csv_object_path(self, bucket_name: str, prefix: str) -> str:
        """指定プレフィックス下のCSVファイルパスを取得"""
        objects = self.list_objects_with_prefix(bucket_name, prefix)
        csv_objects = [obj for obj in objects if obj.endswith('.csv')]
        
        if not csv_objects:
            raise ValueError(f"No CSV files found with prefix: {prefix}")
        
        # 最初のCSVファイルを返す（通常は1つのはず）
        return f"s3://{bucket_name}/{csv_objects[0]}"


@resource(
    config_schema={
        "endpoint": str,
        "access_key": str,
        "secret_key": str,
        "secure": bool,
    }
)
def minio_client(init_context: InitResourceContext) -> MinIOClient:
    """MinIO接続リソース"""
    config = init_context.resource_config
    return MinIOClient(
        endpoint=config["endpoint"],
        access_key=config["access_key"],
        secret_key=config["secret_key"],
        secure=config["secure"]
    )
