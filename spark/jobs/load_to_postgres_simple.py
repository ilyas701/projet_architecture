"""
Simple Spark ETL job to load data from MinIO to PostgreSQL
Used for testing the data pipeline
"""
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    """Main ETL pipeline"""
    
    # ==========================================
    # Create Spark Session
    # ==========================================
    logger.info("=" * 80)
    logger.info("Creating Spark Session...")
    logger.info("=" * 80)
    
    spark = SparkSession.builder \
        .appName("NewsAnalyticsETL") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", 
                "org.postgresql:postgresql:42.6.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.261") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    logger.info(f"✓ Spark version: {spark.version}")
    logger.info(f"✓ Spark master: {spark.sparkContext.master()}")
    
    # ==========================================
    # MinIO Configuration
    # ==========================================
    logger.info("=" * 80)
    logger.info("Configuring MinIO S3A access...")
    logger.info("=" * 80)
    
    spark.conf.set("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    spark.conf.set("spark.hadoop.fs.s3a.access.key", "minioadmin")
    spark.conf.set("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
    spark.conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    
    logger.info("✓ MinIO S3A configuration applied")
    
    # ==========================================
    # Read from MinIO Silver Layer
    # ==========================================
    logger.info("=" * 80)
    logger.info("Reading articles from MinIO Silver layer...")
    logger.info("=" * 80)
    
    try:
        silver_path = "s3a://silver/articles/"
        logger.info(f"Reading from: {silver_path}")
        
        df = spark.read \
            .option("recursiveFileLookup", "true") \
            .option("multiLine", "true") \
            .json(silver_path)
        
        row_count = df.count()
        logger.info(f"✓ Successfully read {row_count} articles from Silver")
        
        if row_count == 0:
            logger.warning("⚠ WARNING: No articles found in Silver layer!")
            logger.warning("Please check if Bronze → Silver transformation completed.")
            spark.stop()
            return False
        
        df.printSchema()
        df.limit(3).show(truncate=False)
        
    except Exception as e:
        logger.error(f"✗ Error reading from MinIO: {str(e)}")
        logger.error(f"Exception: {e.__class__.__name__}")
        spark.stop()
        return False
    
    # ==========================================
    # Transform Data
    # ==========================================
    logger.info("=" * 80)
    logger.info("Transforming data...")
    logger.info("=" * 80)
    
    try:
        df_transformed = df.select(
            col("title"),
            col("content"),
            col("author"),
            col("url"),
            col("source"),
            col("category"),
            col("language"),
            col("publication_date"),
            col("consumed_at"),
            col("word_count").cast("int"),
            lit(False).alias("is_duplicate"),
            lit(1.0).alias("quality_score"),
            lit("spark_pipeline").alias("data_source"),
            current_timestamp().alias("created_at"),
            current_timestamp().alias("updated_at")
        )
        
        transform_count = df_transformed.count()
        logger.info(f"✓ Transformed {transform_count} records")
        
    except Exception as e:
        logger.error(f"✗ Error transforming data: {str(e)}")
        spark.stop()
        return False
    
    # ==========================================
    # PostgreSQL Configuration
    # ==========================================
    logger.info("=" * 80)
    logger.info("Configuring PostgreSQL JDBC connection...")
    logger.info("=" * 80)
    
    postgres_host = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port = os.getenv("POSTGRES_PORT", "5432")
    postgres_user = os.getenv("POSTGRES_USER", "admin")
    postgres_password = os.getenv("POSTGRES_PASSWORD", "admin")
    postgres_db = os.getenv("POSTGRES_DB", "news_dw")
    
    jdbc_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}"
    
    jdbc_properties = {
        "user": postgres_user,
        "password": postgres_password,
        "driver": "org.postgresql.Driver"
    }
    
    logger.info(f"✓ PostgreSQL URL: {jdbc_url}")
    logger.info(f"✓ User: {postgres_user}")
    logger.info(f"✓ Database: {postgres_db}")
    
    # ==========================================
    # Write to PostgreSQL
    # ==========================================
    logger.info("=" * 80)
    logger.info("Writing data to PostgreSQL fact_articles table...")
    logger.info("=" * 80)
    
    try:
        df_transformed.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", "fact_articles") \
            .option("user", postgres_user) \
            .option("password", postgres_password) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        
        logger.info("✓ Successfully wrote data to PostgreSQL")
        
    except Exception as e:
        logger.error(f"✗ Error writing to PostgreSQL: {str(e)}")
        logger.error(f"Exception: {e.__class__.__name__}")
        spark.stop()
        return False
    
    # ==========================================
    # Verify Write
    # ==========================================
    logger.info("=" * 80)
    logger.info("Verifying data in PostgreSQL...")
    logger.info("=" * 80)
    
    try:
        df_verify = spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", "fact_articles") \
            .option("user", postgres_user) \
            .option("password", postgres_password) \
            .option("driver", "org.postgresql.Driver") \
            .load()
        
        verify_count = df_verify.count()
        logger.info(f"✓ Total records in fact_articles: {verify_count}")
        
        if verify_count > 0:
            logger.info("✓ Data successfully verified in PostgreSQL")
        else:
            logger.warning("⚠ WARNING: No records found in fact_articles after write!")
        
    except Exception as e:
        logger.warning(f"⚠ Could not verify write: {str(e)}")
    
    # ==========================================
    # Generate Analytics (Optional)
    # ==========================================
    logger.info("=" * 80)
    logger.info("Generating analytics_daily_stats...")
    logger.info("=" * 80)
    
    try:
        daily_stats_query = """
        INSERT INTO analytics_daily_stats (
            date,
            source_id,
            category_id,
            article_count,
            avg_word_count,
            quality_avg,
            created_at
        )
        SELECT
            DATE(publication_date) as date,
            1 as source_id,
            1 as category_id,
            COUNT(*) as article_count,
            CAST(AVG(word_count) AS DECIMAL(8,2)) as avg_word_count,
            CAST(AVG(quality_score) AS DECIMAL(3,2)) as quality_avg,
            NOW() as created_at
        FROM fact_articles
        WHERE publication_date IS NOT NULL
        GROUP BY DATE(publication_date)
        ON CONFLICT (date, source_id, category_id) DO UPDATE
        SET 
            article_count = EXCLUDED.article_count,
            avg_word_count = EXCLUDED.avg_word_count,
            quality_avg = EXCLUDED.quality_avg,
            updated_at = NOW()
        """
        logger.info("Analytics generation query prepared")
        
    except Exception as e:
        logger.warning(f"⚠ Analytics generation skipped: {str(e)}")
    
    # ==========================================
    # Cleanup
    # ==========================================
    logger.info("=" * 80)
    logger.info("Closing Spark session...")
    logger.info("=" * 80)
    
    spark.stop()
    logger.info("✓ Spark session closed successfully")
    
    return True


if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
