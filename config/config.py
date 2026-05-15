"""
Configuration centrale du projet Big Data
"""
import os
from pathlib import Path
from dataclasses import dataclass
from typing import List
from dotenv import load_dotenv

# Charger les variables d'environnement
load_dotenv()

# Base paths
PROJECT_ROOT = Path(__file__).parent.parent
DATA_PATH = PROJECT_ROOT / "data"
LOGS_PATH = PROJECT_ROOT / "logs"

@dataclass
class PostgresConfig:
    """Configuration PostgreSQL"""
    host: str = os.getenv("POSTGRES_HOST", "localhost")
    port: int = int(os.getenv("POSTGRES_PORT", 5432))
    user: str = os.getenv("POSTGRES_USER", "admin")
    password: str = os.getenv("POSTGRES_PASSWORD", "admin")
    database: str = os.getenv("POSTGRES_DB", "news_dw")
    
    @property
    def connection_string(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


@dataclass
class MinIOConfig:
    """Configuration MinIO"""
    endpoint: str = os.getenv("MINIO_HOST", "localhost")
    port: int = int(os.getenv("MINIO_PORT", 9000))
    access_key: str = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key: str = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
    
    # Buckets
    bucket_bronze: str = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
    bucket_silver: str = os.getenv("MINIO_BUCKET_SILVER", "silver")
    bucket_gold: str = os.getenv("MINIO_BUCKET_GOLD", "gold")
    
    @property
    def url(self) -> str:
        return f"{self.endpoint}:{self.port}"


@dataclass
class KafkaConfig:
    """Configuration Kafka"""
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    
    # Topics
    topic_articles: str = os.getenv("KAFKA_TOPIC_ARTICLES", "news-articles")
    topic_processed: str = os.getenv("KAFKA_TOPIC_PROCESSED", "processed-articles")
    
    # Consumer groups
    group_bronze: str = "bronze-layer"
    group_silver: str = "silver-layer"
    group_gold: str = "gold-layer"


@dataclass
class SparkConfig:
    """Configuration Spark"""
    master_url: str = os.getenv("SPARK_MASTER_URL", "spark://localhost:7077")
    app_name: str = "news-analytics"


@dataclass
class ScraperConfig:
    """Configuration Web Scraping"""
    interval_hours: int = int(os.getenv("SCRAPE_INTERVAL_HOURS", 1))
    max_workers: int = int(os.getenv("MAX_WORKERS", 5))
    request_timeout: int = int(os.getenv("REQUEST_TIMEOUT", 30))
    user_agent: str = os.getenv("USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
    
    # Sources
    sources: List[dict] = None
    
    def __post_init__(self):
        if self.sources is None:
            self.sources = [
                {"name": "hespress", "url": "https://www.hespress.com/", "country": "MA"},
                {"name": "cnn", "url": "https://www.cnn.com/", "country": "US"},
                {"name": "bbc", "url": "https://www.bbc.com/news", "country": "UK"},
                {"name": "reuters", "url": "https://www.reuters.com/", "country": "US"},
            ]


# Instances globales
postgres = PostgresConfig()
minio = MinIOConfig()
kafka = KafkaConfig()
spark = SparkConfig()
scraper = ScraperConfig()

# Logging
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_FORMAT = os.getenv("LOG_FORMAT", "json")
