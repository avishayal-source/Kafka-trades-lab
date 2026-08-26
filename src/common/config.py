from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"

    topic_raw: str = "market.trades.raw"
    topic_anomalies: str = "market.trades.anomalies"
    topic_flagged: str = "market.trades.flagged"
    topic_incidents: str = "market.trades.incidents"
    topic_dlq: str = "market.trades.dlq"

    symbol_limit: int = 200

    zscore_window: int = 100
    zscore_threshold: float = 3.5

    llm_provider: str = "openai"
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    anthropic_api_key: str = ""
    anthropic_model: str = "claude-3-5-haiku-latest"
    llm_max_calls_per_minute: int = 10

    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_database: str = "market"
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse123"


settings = Settings()
