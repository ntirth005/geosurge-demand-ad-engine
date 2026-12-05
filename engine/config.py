"""Pydantic v2 settings for GeoSurge FastAPI engine with fail-fast production secret checks."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_INSECURE_DEV_SECRETS: frozenset[str] = frozenset(
    {
        "",
        "dev-write-key-change-me",
        "dev-internal-token-change-me",
        "dev-hmac-secret-change-me",
        "geosurge_dev",
        "geosurge_secret_key",
        "changeme",
        "secret",
    }
)


class EngineSettings(BaseSettings):
    """Canonical runtime configuration loaded from `.env` and environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # Runtime modes
    app_env: Literal["development", "test", "production"] = "development"
    deployment_mode: Literal["full", "cloud_lite"] = "full"
    analytics_backend: Literal["clickhouse", "postgres"] = "clickhouse"
    webhook_target_mode: Literal["sandbox", "live"] = "sandbox"
    cloud_lite_embed_sandbox: bool = False
    readonly_demo_mode: bool = False

    # Security & auth
    api_write_key: str = "dev-write-key-change-me"
    internal_service_token: str = "dev-internal-token-change-me"
    webhook_secret: str = "dev-hmac-secret-change-me"
    allowed_origins: str = "http://localhost:8501,http://localhost:3000"

    # PostgreSQL 17 OLTP
    database_url: str | None = None
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "geosurge_oltp"
    postgres_user: str = "geosurge"
    postgres_password: str = "geosurge_dev"

    # ClickHouse OLAP
    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_db: str = "geosurge_olap"
    clickhouse_user: str = "geosurge"
    clickhouse_password: str = "geosurge_dev"

    # Streaming / Lakehouse health & ingest
    kafka_bootstrap_servers: str = "kafka:9092"
    iceberg_rest_uri: str = "http://iceberg-rest:8181"
    s3_endpoint: str = "http://seaweedfs-s3:8333"
    aws_region: str = "us-east-1"
    s3_bucket: str = "geosurge-warehouse"
    aws_access_key_id: str = "geosurge_admin"
    aws_secret_access_key: str = "geosurge_secret_key"

    # Downstream services & operational webhooks
    ad_sandbox_url: str = "http://ad-sandbox:8001"
    alert_webhook_url: str = ""
    approval_webhook_url: str = ""
    slack_signing_secret: str = ""

    # Vendor POS webhook secrets
    shopify_webhook_secret: str = ""
    petpooja_webhook_secret: str = ""
    urbanpiper_webhook_secret: str = ""

    # Supply circuit breaker & sweeper
    supply_telemetry_ttl_minutes: int = 45
    rule_eval_interval_seconds: int = 60
    outbox_sweep_interval_seconds: int = 30

    # Live ad platform credentials (required when webhook_target_mode=live)
    meta_ad_account_id: str = ""
    meta_system_user_token: str = ""
    google_ads_customer_id: str = ""
    google_ads_developer_token: str = ""
    google_ads_refresh_token: str = ""

    # Optional multi-factor external signal APIs (auto-fallback to synthetic when blank)
    cricketdata_api_key: str = ""
    thesportsdb_api_key: str = ""
    football_data_api_key: str = ""
    tomtom_api_key: str = ""
    here_api_key: str = ""
    ticketmaster_api_key: str = ""
    predicthq_api_token: str = ""
    enable_osm_overpass_live: bool = False

    @property
    def async_database_url(self) -> str:
        """Return SQLAlchemy async database URL (converting postgres:// if supplied by PaaS)."""
        if self.database_url:
            url = self.database_url
            if url.startswith("postgres://"):
                url = url.replace("postgres://", "postgresql+asyncpg://", 1)
            elif url.startswith("postgresql://") and "+asyncpg" not in url:
                url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
            return url
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def sync_database_url(self) -> str:
        """Return synchronous SQLAlchemy URL for Alembic migrations."""
        url = self.async_database_url
        return url.replace("+asyncpg", "+psycopg2").replace("+aiosqlite", "")

    @property
    def cors_origins_list(self) -> list[str]:
        return [origin.strip() for origin in self.allowed_origins.split(",") if origin.strip()]

    @model_validator(mode="after")
    def validate_production_secrets(self) -> EngineSettings:
        """Fail fast at startup when `APP_ENV=production` has weak or default dev secrets."""
        if self.app_env != "production":
            return self

        required_secrets = {
            "WEBHOOK_SECRET": self.webhook_secret,
            "INTERNAL_SERVICE_TOKEN": self.internal_service_token,
            "API_WRITE_KEY": self.api_write_key,
            "POSTGRES_PASSWORD": self.postgres_password,
        }
        if self.deployment_mode == "full":
            required_secrets["AWS_SECRET_ACCESS_KEY"] = self.aws_secret_access_key

        for env_name, val in required_secrets.items():
            cleaned = (val or "").strip()
            if not cleaned or cleaned in _INSECURE_DEV_SECRETS or len(cleaned) < 24:
                raise ValueError(
                    f"Production security violation: {env_name} must be a non-default secret >= 24 characters."
                )

        if self.webhook_target_mode == "live":
            if not self.meta_system_user_token and not self.google_ads_developer_token:
                raise ValueError(
                    "Production live ad mode requires META_SYSTEM_USER_TOKEN or GOOGLE_ADS_DEVELOPER_TOKEN."
                )
        return self


@lru_cache(maxsize=1)
def get_settings() -> EngineSettings:
    """Return cached EngineSettings instance."""
    return EngineSettings()
