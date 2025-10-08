from dagster import ConfigurableResource


class MinIOResource(ConfigurableResource):
    endpoint: str
    access_key: str
    secret_key: str


class PostgresResource(ConfigurableResource):
    host: str
    port: int
    database: str
    user: str
    password: str


minio_resource = MinIOResource(
    endpoint="192.168.0.6:9000",
    access_key="minio",
    secret_key="minio123",
)

postgres_resource = PostgresResource(
    host="192.168.0.5",
    port=5432,
    database="postgres",
    user="postgres",
    password="postgres",
)
