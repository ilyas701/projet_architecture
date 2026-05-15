"""Configuration module"""
from .config import postgres, minio, kafka, spark, scraper, ProjectConfig

__all__ = ["postgres", "minio", "kafka", "spark", "scraper"]
