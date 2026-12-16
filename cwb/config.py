import json
from pathlib import Path
from typing import Annotated, Any

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


def _parse_str_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(item).strip() for item in value if str(item).strip()]
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return []
        if raw.startswith("["):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    return [str(item).strip() for item in parsed if str(item).strip()]
            except json.JSONDecodeError:
                pass
        return [item.strip() for item in raw.split(",") if item.strip()]
    raise ValueError(f"Expected a list or comma-separated string, got {type(value).__name__}.")


def _parse_str_dict(value: Any) -> dict[str, str]:
    if value is None:
        return {}
    if isinstance(value, dict):
        return {
            str(k).strip(): str(v).strip()
            for k, v in value.items()
            if v is not None and str(k).strip() and str(v).strip()
        }
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return {}
        if raw.startswith("{"):
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("Model map JSON must be an object.")
            return {
                str(k).strip(): str(v).strip()
                for k, v in parsed.items()
                if v is not None and str(k).strip() and str(v).strip()
            }
        result: dict[str, str] = {}
        for pair in raw.split(","):
            pair = pair.strip()
            if not pair:
                continue
            if "=" not in pair:
                raise ValueError(f"Invalid model map entry {pair!r}; expected key=value.")
            key, val = pair.split("=", 1)
            key, val = key.strip(), val.strip()
            if key and val:
                result[key] = val
        return result
    raise ValueError(f"Expected a dict or key=value string, got {type(value).__name__}.")


class Settings(BaseSettings):
    """Centralized configuration for ChatGPT Worker Bridge.

    Precedence: OS environment variables > .env file > code defaults.
    Both CWB_* prefixed variables and standard aliases (e.g. HOST, PORT, API_KEY) are supported.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Server
    host: str = Field(default="127.0.0.1", validation_alias=AliasChoices("CWB_HOST", "HOST"))
    port: int = Field(default=8765, validation_alias=AliasChoices("CWB_PORT", "PORT"))
    provider: str = Field(default="mock", validation_alias=AliasChoices("CWB_PROVIDER", "PROVIDER"))
    max_concurrent: int = Field(
        default=4, validation_alias=AliasChoices("CWB_MAX_CONCURRENT", "MAX_CONCURRENT")
    )
    app_env: str = Field(default="development", validation_alias=AliasChoices("CWB_APP_ENV", "APP_ENV"))
    log_level: str = Field(default="INFO", validation_alias=AliasChoices("CWB_LOG_LEVEL", "LOG_LEVEL"))
    log_format: str = Field(default="", validation_alias=AliasChoices("CWB_LOG_FORMAT", "LOG_FORMAT"))
    allowed_hosts: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1"],
        validation_alias=AliasChoices("CWB_ALLOWED_HOSTS", "ALLOWED_HOSTS"),
    )
    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        validation_alias=AliasChoices("CWB_CORS_ORIGINS", "CORS_ORIGINS"),
    )

    # Security & Rate Limiting
    api_key: str = Field(default="", validation_alias=AliasChoices("CWB_API_KEY", "API_KEY"))
    auth_all_endpoints: bool = Field(
        default=False, validation_alias=AliasChoices("CWB_AUTH_ALL_ENDPOINTS", "AUTH_ALL_ENDPOINTS")
    )
    rate_limit_enabled: bool = Field(
        default=False, validation_alias=AliasChoices("CWB_RATE_LIMIT_ENABLED", "RATE_LIMIT_ENABLED")
    )
    rate_limit_window_ms: int = Field(
        default=60_000, validation_alias=AliasChoices("CWB_RATE_LIMIT_WINDOW_MS", "RATE_LIMIT_WINDOW_MS")
    )
    rate_limit_max_requests: int = Field(
        default=30,
        validation_alias=AliasChoices("CWB_RATE_LIMIT_MAX_REQUESTS", "RATE_LIMIT_MAX_REQUESTS"),
    )

    # Upstream OpenAI-compatible Provider
    upstream_base_url: str = Field(
        default="https://api.openai.com/v1",
        validation_alias=AliasChoices("CWB_UPSTREAM_BASE_URL", "UPSTREAM_BASE_URL"),
    )
    upstream_api_key: str = Field(
        default="",
        validation_alias=AliasChoices("CWB_UPSTREAM_API_KEY", "UPSTREAM_API_KEY"),
    )
    upstream_default_model: str = Field(
        default="gpt-4o-mini",
        validation_alias=AliasChoices("CWB_UPSTREAM_DEFAULT_MODEL", "UPSTREAM_DEFAULT_MODEL", "DEFAULT_MODEL"),
    )
    upstream_models: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        validation_alias=AliasChoices("CWB_UPSTREAM_MODELS", "UPSTREAM_MODELS"),
    )
    upstream_model_map: Annotated[dict[str, str], NoDecode] = Field(
        default_factory=dict,
        validation_alias=AliasChoices("CWB_UPSTREAM_MODEL_MAP", "UPSTREAM_MODEL_MAP"),
    )
    upstream_timeout_seconds: float = Field(
        default=120.0,
        validation_alias=AliasChoices(
            "CWB_UPSTREAM_TIMEOUT_SECONDS", "UPSTREAM_TIMEOUT_SECONDS", "REQUEST_TIMEOUT_SECONDS"
        ),
    )
    upstream_max_retries: int = Field(
        default=3,
        validation_alias=AliasChoices("CWB_UPSTREAM_MAX_RETRIES", "UPSTREAM_MAX_RETRIES", "MAX_RETRIES"),
    )
    upstream_retry_base_seconds: float = Field(
        default=0.5,
        validation_alias=AliasChoices("CWB_UPSTREAM_RETRY_BASE_SECONDS", "UPSTREAM_RETRY_BASE_SECONDS"),
    )
    upstream_allow_any_model: bool = Field(
        default=True,
        validation_alias=AliasChoices("CWB_UPSTREAM_ALLOW_ANY_MODEL", "UPSTREAM_ALLOW_ANY_MODEL"),
    )

    # Extension WebSocket Provider (M2)
    extension_token: str = Field(
        default="", validation_alias=AliasChoices("CWB_EXTENSION_TOKEN", "EXTENSION_TOKEN")
    )
    extension_heartbeat_interval_s: float = Field(
        default=20.0,
        validation_alias=AliasChoices("CWB_EXTENSION_HEARTBEAT_INTERVAL_S", "EXTENSION_HEARTBEAT_INTERVAL_S"),
    )
    extension_heartbeat_timeout_s: float = Field(
        default=10.0,
        validation_alias=AliasChoices("CWB_EXTENSION_HEARTBEAT_TIMEOUT_S", "EXTENSION_HEARTBEAT_TIMEOUT_S"),
    )
    extension_queue_timeout_s: float = Field(
        default=30.0,
        validation_alias=AliasChoices("CWB_EXTENSION_QUEUE_TIMEOUT_S", "EXTENSION_QUEUE_TIMEOUT_S"),
    )
    extension_models: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["default", "gpt-4o", "gpt-4o-mini", "o3-mini"],
        validation_alias=AliasChoices("CWB_EXTENSION_MODELS", "EXTENSION_MODELS"),
    )

    @field_validator("api_key")
    @classmethod
    def strip_api_key(cls, value: str) -> str:
        return value.strip()

    @field_validator("port")
    @classmethod
    def validate_port(cls, value: int) -> int:
        if not 1 <= value <= 65535:
            raise ValueError("port must be between 1 and 65535.")
        return value

    @field_validator("max_concurrent")
    @classmethod
    def clamp_max_concurrent(cls, value: int) -> int:
        return max(1, value)

    @field_validator("rate_limit_window_ms")
    @classmethod
    def clamp_rate_limit_window_ms(cls, value: int) -> int:
        return max(100, value)

    @field_validator("rate_limit_max_requests")
    @classmethod
    def clamp_rate_limit_max_requests(cls, value: int) -> int:
        return max(1, value)

    @field_validator("upstream_timeout_seconds")
    @classmethod
    def clamp_upstream_timeout(cls, value: float) -> float:
        return max(1.0, value)

    @field_validator("upstream_max_retries")
    @classmethod
    def clamp_upstream_max_retries(cls, value: int) -> int:
        return max(1, value)

    @field_validator("upstream_retry_base_seconds")
    @classmethod
    def clamp_upstream_retry_base(cls, value: float) -> float:
        return max(0.0, value)

    @field_validator("extension_heartbeat_interval_s", "extension_heartbeat_timeout_s", "extension_queue_timeout_s")
    @classmethod
    def clamp_positive_float(cls, value: float) -> float:
        return max(1.0, value)

    @field_validator("allowed_hosts", "cors_origins", "upstream_models", "extension_models", mode="before")
    @classmethod
    def parse_lists(cls, value: Any) -> list[str]:
        return _parse_str_list(value)

    @field_validator("upstream_model_map", mode="before")
    @classmethod
    def parse_model_map(cls, value: Any) -> dict[str, str]:
        return _parse_str_dict(value)

    @property
    def effective_log_format(self) -> str:
        fmt = self.log_format.strip().lower()
        if fmt in {"json", "text"}:
            return fmt
        return "json" if self.app_env.strip().lower() == "production" else "text"


def load_settings(env_file: str | Path | None = None) -> Settings:
    """Load Settings with precedence: OS env > env_file (or .env) > defaults."""
    if env_file is not None:
        return Settings(_env_file=env_file)
    return Settings()
