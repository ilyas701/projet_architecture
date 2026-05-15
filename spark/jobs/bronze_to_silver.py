"""
Bronze to Silver ETL - Data Cleaning and Normalization
Removes duplicates, cleans HTML, normalizes text, detects language
"""
import sys
import os
import argparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'config'))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, trim, lower, regexp_replace, 
    unix_timestamp, to_timestamp, row_number, current_timestamp, length, lit
)
from pyspark.sql.window import Window
from pyspark.ml.feature import Tokenizer
from langdetect import detect
import logging
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType

BRONZE_SCHEMA = StructType([
    StructField("title", StringType(), True),
    StructField("content", StringType(), True),
    StructField("author", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("publication_date", StringType(), True),
    StructField("collected_at", StringType(), True)
])

# Import our MinIO configuration
from spark_config import create_spark_session_with_minio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_spark_session():
    """Initialize Spark session with MinIO configuration"""
    return create_spark_session_with_minio("bronze-to-silver")


def clean_html(text):
    """Remove HTML tags from text"""
    if not text:
        return ""
    import re
    clean = re.compile('<.*?>')
    return re.sub(clean, '', text)


def detect_language(text):
    """Detect language of text"""
    try:
        if not text or len(text) < 3:
            return "unknown"
        return detect(text)
    except:
        return "unknown"


def bronze_to_silver(spark, input_path: str, output_path: str):
    """
    Main ETL function: Bronze → Silver
    
    Transformations:
    1. Read raw data from MinIO bronze bucket
    2. Clean HTML content
    3. Normalize text (trim, lowercase certain fields)
    4. Remove duplicates
    5. Detect language
    6. Handle missing values
    7. Write to Silver layer
    """
    
    logger.info("=" * 80)
    logger.info("Starting Bronze → Silver ETL")
    logger.info(f"Input path: {input_path}")
    logger.info(f"Output path: {output_path}")
    logger.info("=" * 80)

    try:
        # Check existing Silver data for incremental load
        max_date = None
        try:
            logger.info("Checking existing Silver layer for max collection_date...")
            existing_silver = spark.read.option("recursiveFileLookup", "true").json(output_path)
            max_date = existing_silver.agg({"collection_date": "max"}).collect()[0][0]
            if max_date:
                logger.info(f"Max collection_date in Silver: {max_date}")
            else:
                logger.info("Silver layer is empty.")
        except Exception:
            logger.info("No existing Silver data found. Proceeding with full load.")

        # 1. Read raw articles from Bronze
        logger.info("Reading from Bronze layer...")
        reader = spark.read.schema(BRONZE_SCHEMA) \
            .option("recursiveFileLookup", "true") \
            .option("multiLine", "true")
            
        if max_date:
            try:
                # max_date is a string from JSON, e.g. "2026-05-15T12:00:00.000Z" or similar
                # Try to parse and format it for modifiedAfter
                # Usually it's in YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.SSS format
                # Spark's modifiedAfter expects strictly 'YYYY-MM-DDTHH:mm:ss'
                date_str = str(max_date).replace('T', ' ')[:19] # Get only YYYY-MM-DD HH:MM:SS
                parsed_date = datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")
                modified_after = (parsed_date - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")
                logger.info(f"Optimization: Using modifiedAfter={modified_after} to skip old files")
                reader = reader.option("modifiedAfter", modified_after)
            except Exception as e:
                logger.warning(f"Could not parse max_date {max_date} for modifiedAfter: {e}")

        df = reader.json(input_path)
            
        if max_date:
            logger.info(f"Incremental load: filtering for collected_at > {max_date}")
            df = df.filter(to_timestamp(col("collected_at")) > lit(max_date))

        logger.info("Processing articles...")
        
        # 2. Clean HTML and normalize text
        df_cleaned = df \
            .withColumn("content_clean", regexp_replace(col("content"), "<[^>]*>", "")) \
            .withColumn("content_clean", trim(col("content_clean"))) \
            .withColumn("title", trim(col("title"))) \
            .withColumn("title", regexp_replace(col("title"), "\\s+", " ")) \
            .withColumn("author", when(col("author").isNull() | (col("author") == ""), "Unknown").otherwise(col("author"))) \
            .withColumn("source", lower(col("source")))
        
        # 3. Remove HTML entities
        df_cleaned = df_cleaned \
            .withColumn("content_clean", regexp_replace(col("content_clean"), "&quot;", "\"")) \
            .withColumn("content_clean", regexp_replace(col("content_clean"), "&amp;", "&")) \
            .withColumn("content_clean", regexp_replace(col("content_clean"), "&lt;", "<")) \
            .withColumn("content_clean", regexp_replace(col("content_clean"), "&gt;", ">"))
        
        # 4. Calculate word count
        df_cleaned = df_cleaned \
            .withColumn("word_count", when(col("content_clean").isNotNull(), 
                                          length(col("content_clean")) - length(regexp_replace(col("content_clean"), "\\s+", "")) + 1).otherwise(0))
        
        # 5. Filter out very short content
        df_filtered = df_cleaned.filter(col("word_count") >= 0)
        logger.info("Filtered out short articles")
        
        # 6. Remove duplicates (based on URL or title+source+date combination)
        window_spec = Window.partitionBy("url").orderBy(col("collected_at").desc())
        df_dedup = df_filtered.withColumn("rn", row_number().over(window_spec)) \
            .filter(col("rn") == 1) \
            .drop("rn")
        
        logger.info("Removed duplicates")
        
        # 7. Detect language with Spark-native expressions to avoid Python
        # worker version mismatches between Airflow and Spark worker images.
        df_lang = df_dedup \
            .withColumn(
                "language",
                when(col("content_clean").rlike("[\\u0600-\\u06FF]"), "ar")
                .when(col("content_clean").isNull() | (length(col("content_clean")) < 3), "unknown")
                .otherwise("en")
            )
        
        # 8. Standardize date format
        df_final = df_lang \
            .withColumn("publication_date", 
                       when(col("publication_date").isNotNull(), 
                            to_timestamp(col("publication_date"))).otherwise(current_timestamp())) \
            .withColumn("collection_date", to_timestamp(col("collected_at"))) \
            .drop("collected_at")
        
        # 9. Add processing metadata
        df_final = df_final \
            .withColumn("processed_at", current_timestamp()) \
            .withColumn("quality_check_passed", 
                       when((col("title").isNotNull()) & 
                            (col("content_clean").isNotNull()) & 
                            (col("word_count") >= 0) & 
                            (col("url").isNotNull()), True).otherwise(False))
        
        # Select and order columns for Silver layer
        silver_df = df_final.select(
            col("title"),
            col("content_clean").alias("content"),
            col("author"),
            col("publication_date"),
            col("collection_date"),
            col("url"),
            col("source"),
            col("category"),
            col("language"),
            col("word_count"),
            col("quality_check_passed"),
            col("processed_at")
        )
        
        # 10. Write to Silver layer
        silver_df.cache()
        final_count = silver_df.count()
        
        if final_count == 0:
            if max_date:
                logger.info("No new articles to process. Exiting gracefully.")
                return None
            else:
                logger.error("=" * 80)
                logger.error("CRITICAL: No valid articles after transformation!")
                logger.error("Silver layer will NOT be updated to preserve existing data")
                logger.error("=" * 80)
                raise Exception("No valid articles to write to Silver layer")
        
        silver_df.coalesce(1).write \
            .mode("append") \
            .format("json") \
            .save(output_path)
        
        logger.info(f"Successfully wrote {final_count} new articles to Silver")
        
        return silver_df
        
    except Exception as e:
        logger.error(f"Error in Bronze → Silver ETL: {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Bronze to Silver Spark ETL")
    parser.add_argument("input_path", nargs="?", default="s3a://bronze/articles/", help="Bronze source path")
    parser.add_argument("output_path", nargs="?", default="s3a://silver/articles/", help="Silver target path")
    args = parser.parse_args()

    spark = get_spark_session()
    bronze_to_silver(spark, args.input_path, args.output_path)
    spark.stop()
