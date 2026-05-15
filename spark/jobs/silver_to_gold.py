"""
Silver to Gold ETL - Analytics and Aggregations
Creates trending topics, daily statistics, source rankings, keyword analysis
"""
import sys
import os
import argparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'config'))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, count, avg, max, min, collect_list,
    date_format, to_date, row_number, desc, asc,
    split, explode, lower, trim, length,
    current_timestamp, expr, to_timestamp
)
from pyspark.sql.window import Window
import logging
from datetime import datetime, timedelta

# Import our MinIO configuration
from spark_config import create_spark_session_with_minio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_spark_session():
    """Initialize Spark session with MinIO configuration"""
    return create_spark_session_with_minio("silver-to-gold")


def silver_to_gold(spark, input_path: str, output_path: str):
    """
    Main ETL function: Silver → Gold
    
    Creates:
    1. Trending topics (keywords frequency analysis)
    2. Daily statistics (articles per source/category)
    3. Source rankings (quality, volume, activity)
    4. Keyword analysis
    5. Category distribution
    """
    
    logger.info("=" * 80)
    logger.info("Starting Silver → Gold ETL")
    logger.info(f"Input path: {input_path}")
    logger.info(f"Output path: {output_path}")
    logger.info("=" * 80)

    try:
        # 1. Read cleaned data from Silver
        logger.info("Reading from Silver layer...")
        spark.conf.set("spark.sql.files.ignoreMissingFiles", "true")
        df = spark.read \
            .option("ignoreMissingFiles", "true") \
            .json(input_path)
        silver_count = df.count()
        logger.info(f"Read {silver_count} articles from Silver")

        if silver_count == 0:
            logger.error("=" * 80)
            logger.error("CRITICAL: No articles found in Silver layer!")
            logger.error("This indicates:")
            logger.error("  1. Bronze to Silver step failed or produced no data")
            logger.error("  2. MinIO Silver bucket is empty")
            logger.error("  3. Path configuration issue")
            logger.error("=" * 80)
            raise Exception("No data in Silver layer to process")
        
        # 2. Create date column for grouping
        df = df.withColumn("article_date", to_date(col("publication_date")))
        
        # 3. TRENDING TOPICS
        # Extract keywords from title and content
        keywords_df = df.select(
            col("article_date"),
            col("source"),
            col("category"),
            split(lower(col("title")), "\\s+").alias("title_words"),
            split(lower(col("content")), "\\s+").alias("content_words")
        )
        
        # Combine and explode keywords
        keywords_df = keywords_df \
            .withColumn("keyword", explode(col("title_words"))) \
            .filter(length(col("keyword")) > 3)  # Only words > 3 chars
        
        # Aggregate trending keywords
        trending_topics = keywords_df.groupBy("article_date", "source", "keyword") \
            .agg(count("*").alias("frequency")) \
            .withColumn("trend_score", col("frequency") / 100.0) \
            .orderBy(desc("frequency"))
        
        logger.info(f"Created {trending_topics.count()} trending topic records")
        
        # 4. DAILY STATISTICS by source and category
        daily_stats = df.groupBy("article_date", "source", "category") \
            .agg(
                count("*").alias("article_count"),
                avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count"),
                avg(when(col("quality_check_passed") == True, 1).otherwise(0)).cast("decimal(3,2)").alias("quality_avg")
            ) \
            .withColumn("processed_at", current_timestamp())
        
        logger.info(f"Created {daily_stats.count()} daily statistics records")
        
        # 5. SOURCE RANKINGS
        source_stats = df.groupBy("source") \
            .agg(
                count("*").alias("total_articles"),
                avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count"),
                max(col("publication_date")).alias("last_article_date"),
                count(when(col("quality_check_passed") == True, 1)).alias("quality_articles")
            ) \
            .withColumn("quality_score", 
                       (col("quality_articles") / col("total_articles") * 100).cast("decimal(5,2)")) \
            .withColumn("active_status", 
                       when(to_timestamp(col("last_article_date")) > expr("current_timestamp() - INTERVAL 7 DAYS"), "Active")
                       .otherwise("Inactive")) \
            .withColumn("processed_at", current_timestamp())
        
        logger.info(f"Created {source_stats.count()} source statistics")
        
        # 6. CATEGORY DISTRIBUTION
        category_stats = df.groupBy("article_date", "category") \
            .agg(
                count("*").alias("article_count"),
                avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count"),
                count(when(col("language") == "en", 1)).alias("english_count"),
                count(when(col("language") == "ar", 1)).alias("arabic_count"),
                count(when(col("language") == "fr", 1)).alias("french_count")
            ) \
            .withColumn("processed_at", current_timestamp())
        
        logger.info(f"Created {category_stats.count()} category statistics")
        
        # 7. LANGUAGE DISTRIBUTION
        language_stats = df.groupBy("article_date", "language") \
            .agg(
                count("*").alias("article_count"),
                avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count")
            ) \
            .withColumn("processed_at", current_timestamp())
        
        logger.info(f"Created {language_stats.count()} language statistics")
        
        # 8. WRITE RESULTS TO GOLD LAYER
        # Create output structure
        gold_data = {
            "trending_topics": trending_topics,
            "daily_stats": daily_stats,
            "source_stats": source_stats,
            "category_stats": category_stats,
            "language_stats": language_stats
        }
        
        for table_name, df_table in gold_data.items():
            output_table_path = f"{output_path}/{table_name}"
            df_table.coalesce(1).write \
                .mode("overwrite") \
                .format("json") \
                .save(output_table_path)
            logger.info(f"Wrote {df_table.count()} records to {output_table_path}")
        
        logger.info("Silver → Gold ETL completed successfully")
        return gold_data
        
    except Exception as e:
        logger.error(f"Error in Silver → Gold ETL: {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Silver to Gold Spark ETL")
    parser.add_argument("input_path", nargs="?", default="s3a://silver/articles/", help="Silver source path")
    parser.add_argument("output_path", nargs="?", default="s3a://gold/", help="Gold target path")
    args = parser.parse_args()

    spark = get_spark_session()
    silver_to_gold(spark, args.input_path, args.output_path)
    spark.stop()
