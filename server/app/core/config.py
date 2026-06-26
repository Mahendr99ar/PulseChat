"""
Centralized app configuration, loaded from environment variables (with
sane local-dev defaults). Using pydantic-settings means every config
value is validated and typed once at startup, instead of os.environ.get()
scattered everywhere with inconsistent defaults/types.
"""
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- Database ---
    database_url: str = "postgresql+asyncpg://chatuser:chatpass@localhost:5432/chatdb"

    # --- Auth ---
    jwt_secret: str = "dev-secret-change-me"  # MUST override via env in any real deployment
    jwt_algorithm: str = "HS256"
    access_token_expire_minutes: int = 60 * 24  # 24h, fine for a demo project

    # --- Server identity (each running instance needs a unique id once we
    # go multi-instance in Phase 3, so every server can tell which local
    # WebSocket connections it owns vs. ones living on other instances) ---
    instance_id: str = "server-1"

    # --- Kafka (used starting Phase 3; harmless if unset in Phase 1/2) ---
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic_messages: str = "chat.messages"
    kafka_topic_presence: str = "chat.presence"
    kafka_consumer_group: str = "chat-server-group"

    # --- Rate limiting (Phase 2) ---
    rate_limit_messages_per_minute: int = 60

    # --- CORS (loosened for local dev; tighten for real deployment) ---
    cors_allow_origins: list[str] = ["*"]


@lru_cache
def get_settings() -> Settings:
    return Settings()
