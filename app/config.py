from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field

class Settings(BaseSettings):
    app_name: str = "PyLogPipe"
    api_key: str = "change-me-in-production"
    redis_url: str = "redis://redis:6379/0"
    redis_buffer_url: str = "redis://redis:6379/1"
    elasticsearch_url: str = "http://elasticsearch:9200"
    elasticsearch_user: str | None = None
    elasticsearch_password: str | None = None
    index_prefix: str = "pylogpipe"
    batch_size: int = 500
    flush_interval_seconds: int = 1
    max_buffer_length: int = 1_000_000
    max_dlq_size: int = Field(default=5_000, ge=1)
    # Elasticsearch retention configuration
    log_retention_days: int = Field(default=30, ge=1)
    es_log_ilm_policy: str = "pylogpipe-retention"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

settings = Settings()
