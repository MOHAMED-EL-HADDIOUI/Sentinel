from pydantic_settings import BaseSettings
class Settings(BaseSettings):
    kafka_bootstrap: str = "kafka:9092"
    clickhouse_host: str = "clickhouse"
    postgres_dsn: str = "postgresql://sentinel:sentinel@postgres:5432/sentinel"
    redis_url: str = "redis://redis:6379/0"
    model_gateway_url: str = "http://model-gateway:8089"
    jwt_secret: str = "dev-secret-change-me"
    tenant: str = "default"
settings = Settings()
