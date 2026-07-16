"""
Configuration Module
====================

Central configuration loader for the Social Media Sentiment Analysis platform.

Responsibilities:
    - Loads base configuration from config.yaml.
    - Overrides values with environment variables when present.
    - Exposes a singleton Settings object via get_settings().
    - Constructs derived values (e.g., PostgreSQL connection URL).

Design Decisions:
    - Uses dataclasses for type safety and immutability.
    - Singleton pattern prevents redundant file I/O on repeated imports.
    - Environment variables always take precedence over YAML values,
      enabling container-level overrides without modifying the config file.

Connections:
    - Used by every module in the project (Spark, SQL, models, etc.).
"""

import os
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Resolve paths
# ---------------------------------------------------------------------------
_CONFIG_DIR = Path(__file__).resolve().parent
_PROJECT_ROOT = _CONFIG_DIR.parent
_CONFIG_YAML_PATH = _CONFIG_DIR / "config.yaml"
_ENV_PATH = _CONFIG_DIR / ".env"

# Load .env file if it exists (does NOT override existing env vars)
if _ENV_PATH.exists():
    load_dotenv(dotenv_path=_ENV_PATH, override=False)


# ---------------------------------------------------------------------------
# Settings Dataclass
# ---------------------------------------------------------------------------
@dataclass(frozen=False)
class KafkaSettings:
    """Kafka connection and consumer configuration."""
    bootstrap_servers: str = "kafka1:19092,kafka2:19093,kafka3:19094"
    topic: str = "tesla_raw"
    starting_offsets: str = "latest"
    max_offsets_per_trigger: int = 500
    fail_on_data_loss: bool = False


@dataclass(frozen=False)
class SparkSettings:
    """Spark application configuration."""
    app_name: str = "SocialMediaSentimentAnalysis"
    master: str = "spark://spark-master:7077"
    log_level: str = "WARN"
    checkpoint_path: str = "/data/social_media_sentiment/checkpoints/streaming"
    shuffle_partitions: int = 4
    streaming_trigger_interval: str = "30 seconds"


@dataclass(frozen=False)
class HdfsSettings:
    """HDFS storage paths."""
    silver_base_path: str = "/data/social_media_sentiment/silver"
    gold_base_path: str = "/data/social_media_sentiment/gold"


@dataclass(frozen=False)
class PostgresSettings:
    """PostgreSQL connection parameters."""
    host: str = "cluster_util_db"
    port: int = 5432
    database: str = "sentiment_db"
    username: str = "sentiment"
    password: str = "sentiment"
    pool_size: int = 5
    max_overflow: int = 10

    @property
    def connection_url(self) -> str:
        """Construct SQLAlchemy connection URL."""
        return (
            f"postgresql+psycopg2://{self.username}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=False)
class AISettings:
    """AI model configuration."""
    sentiment_model: str = "cardiffnlp/twitter-roberta-base-sentiment-latest"
    keyword_method: str = "keybert"
    keyword_top_n: int = 5
    max_token_length: int = 512


@dataclass(frozen=False)
class ProcessingSettings:
    """Data processing parameters."""
    brand: str = "Tesla"
    max_content_length: int = 5000
    batch_retry_attempts: int = 3
    batch_retry_delay_seconds: int = 2


@dataclass(frozen=False)
class Settings:
    """Root settings container aggregating all sub-configurations."""
    kafka: KafkaSettings = field(default_factory=KafkaSettings)
    spark: SparkSettings = field(default_factory=SparkSettings)
    hdfs: HdfsSettings = field(default_factory=HdfsSettings)
    postgresql: PostgresSettings = field(default_factory=PostgresSettings)
    ai: AISettings = field(default_factory=AISettings)
    processing: ProcessingSettings = field(default_factory=ProcessingSettings)


# ---------------------------------------------------------------------------
# YAML + Env Loader
# ---------------------------------------------------------------------------
def _load_yaml_config() -> dict:
    """Load the YAML configuration file."""
    if not _CONFIG_YAML_PATH.exists():
        logger.warning(
            "config.yaml not found at %s — using defaults.", _CONFIG_YAML_PATH
        )
        return {}

    with open(_CONFIG_YAML_PATH, "r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
        return data if isinstance(data, dict) else {}


def _env(key: str, default=None, cast_type=None):
    """
    Read an environment variable with optional type casting.

    Args:
        key: Environment variable name.
        default: Fallback value if the variable is not set.
        cast_type: Type to cast the value to (int, bool, etc.).

    Returns:
        The environment variable value, cast to the appropriate type.
    """
    value = os.environ.get(key, default)
    if value is None:
        return default
    if cast_type is bool:
        return str(value).lower() in ("true", "1", "yes")
    if cast_type is not None:
        return cast_type(value)
    return value


def _build_settings() -> Settings:
    """
    Build the Settings object by merging YAML config with env overrides.

    Priority: Environment Variable > config.yaml > dataclass defaults.
    """
    cfg = _load_yaml_config()

    kafka_cfg = cfg.get("kafka", {})
    spark_cfg = cfg.get("spark", {})
    hdfs_cfg = cfg.get("hdfs", {})
    pg_cfg = cfg.get("postgresql", {})
    ai_cfg = cfg.get("ai", {})
    proc_cfg = cfg.get("processing", {})

    return Settings(
        kafka=KafkaSettings(
            bootstrap_servers=_env(
                "KAFKA_BOOTSTRAP_SERVERS",
                kafka_cfg.get("bootstrap_servers", KafkaSettings.bootstrap_servers),
            ),
            topic=_env(
                "KAFKA_TOPIC",
                kafka_cfg.get("topic", KafkaSettings.topic),
            ),
            starting_offsets=_env(
                "KAFKA_STARTING_OFFSETS",
                kafka_cfg.get("starting_offsets", KafkaSettings.starting_offsets),
            ),
            max_offsets_per_trigger=_env(
                "KAFKA_MAX_OFFSETS_PER_TRIGGER",
                kafka_cfg.get("max_offsets_per_trigger", KafkaSettings.max_offsets_per_trigger),
                cast_type=int,
            ),
            fail_on_data_loss=_env(
                "KAFKA_FAIL_ON_DATA_LOSS",
                kafka_cfg.get("fail_on_data_loss", KafkaSettings.fail_on_data_loss),
                cast_type=bool,
            ),
        ),
        spark=SparkSettings(
            app_name=_env(
                "SPARK_APP_NAME",
                spark_cfg.get("app_name", SparkSettings.app_name),
            ),
            master=_env(
                "SPARK_MASTER",
                spark_cfg.get("master", SparkSettings.master),
            ),
            log_level=_env(
                "SPARK_LOG_LEVEL",
                spark_cfg.get("log_level", SparkSettings.log_level),
            ),
            checkpoint_path=_env(
                "SPARK_CHECKPOINT_PATH",
                spark_cfg.get("checkpoint_path", SparkSettings.checkpoint_path),
            ),
            shuffle_partitions=_env(
                "SPARK_SHUFFLE_PARTITIONS",
                spark_cfg.get("shuffle_partitions", SparkSettings.shuffle_partitions),
                cast_type=int,
            ),
            streaming_trigger_interval=_env(
                "SPARK_STREAMING_TRIGGER_INTERVAL",
                spark_cfg.get("streaming_trigger_interval", SparkSettings.streaming_trigger_interval),
            ),
        ),
        hdfs=HdfsSettings(
            silver_base_path=_env(
                "HDFS_SILVER_BASE_PATH",
                hdfs_cfg.get("silver_base_path", HdfsSettings.silver_base_path),
            ),
            gold_base_path=_env(
                "HDFS_GOLD_BASE_PATH",
                hdfs_cfg.get("gold_base_path", HdfsSettings.gold_base_path),
            ),
        ),
        postgresql=PostgresSettings(
            host=_env(
                "POSTGRES_HOST",
                pg_cfg.get("host", PostgresSettings.host),
            ),
            port=_env(
                "POSTGRES_PORT",
                pg_cfg.get("port", PostgresSettings.port),
                cast_type=int,
            ),
            database=_env(
                "POSTGRES_DB",
                pg_cfg.get("database", PostgresSettings.database),
            ),
            username=_env(
                "POSTGRES_USER",
                pg_cfg.get("username", PostgresSettings.username),
            ),
            password=_env(
                "POSTGRES_PASSWORD",
                pg_cfg.get("password", PostgresSettings.password),
            ),
            pool_size=_env(
                "POSTGRES_POOL_SIZE",
                pg_cfg.get("pool_size", PostgresSettings.pool_size),
                cast_type=int,
            ),
            max_overflow=_env(
                "POSTGRES_MAX_OVERFLOW",
                pg_cfg.get("max_overflow", PostgresSettings.max_overflow),
                cast_type=int,
            ),
        ),
        ai=AISettings(
            sentiment_model=_env(
                "SENTIMENT_MODEL",
                ai_cfg.get("sentiment_model", AISettings.sentiment_model),
            ),
            keyword_method=_env(
                "KEYWORD_METHOD",
                ai_cfg.get("keyword_method", AISettings.keyword_method),
            ),
            keyword_top_n=_env(
                "KEYWORD_TOP_N",
                ai_cfg.get("keyword_top_n", AISettings.keyword_top_n),
                cast_type=int,
            ),
            max_token_length=_env(
                "MAX_TOKEN_LENGTH",
                ai_cfg.get("max_token_length", AISettings.max_token_length),
                cast_type=int,
            ),
        ),
        processing=ProcessingSettings(
            brand=_env(
                "BRAND",
                proc_cfg.get("brand", ProcessingSettings.brand),
            ),
            max_content_length=_env(
                "MAX_CONTENT_LENGTH",
                proc_cfg.get("max_content_length", ProcessingSettings.max_content_length),
                cast_type=int,
            ),
            batch_retry_attempts=_env(
                "BATCH_RETRY_ATTEMPTS",
                proc_cfg.get("batch_retry_attempts", ProcessingSettings.batch_retry_attempts),
                cast_type=int,
            ),
            batch_retry_delay_seconds=_env(
                "BATCH_RETRY_DELAY_SECONDS",
                proc_cfg.get("batch_retry_delay_seconds", ProcessingSettings.batch_retry_delay_seconds),
                cast_type=int,
            ),
        ),
    )


# ---------------------------------------------------------------------------
# Singleton
# ---------------------------------------------------------------------------
_settings_instance: Optional[Settings] = None


def get_settings() -> Settings:
    """
    Return the singleton Settings instance.

    On first call, loads config.yaml and applies environment overrides.
    Subsequent calls return the cached instance.

    Returns:
        Settings: The fully resolved configuration object.
    """
    global _settings_instance
    if _settings_instance is None:
        _settings_instance = _build_settings()
        logger.info("Configuration loaded successfully.")
    return _settings_instance


def get_project_root() -> Path:
    """Return the absolute path to the project root directory."""
    return _PROJECT_ROOT
