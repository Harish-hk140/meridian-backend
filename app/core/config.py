"""Application configuration loaded from environment variables / .env file."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Groq
    groq_api_key: str = ""

    # Database
    database_url: str = "sqlite+aiosqlite:///./sentinel.db"

    # Security
    # Allow monitoring http://localhost/* targets.
    # Set False in production.
    allow_localhost_targets: bool = True

    # Server
    port: int = 8000
    debug: bool = False

    # Blocked IP ranges for SSRF protection (always enforced regardless of allow_localhost_targets)
    # Cloud metadata endpoints that must never be contacted
    blocked_hosts: list[str] = [
        "169.254.169.254",  # AWS / Azure / GCP metadata
        "metadata.google.internal",
        "fd00:ec2::254",
    ]


settings = Settings()
