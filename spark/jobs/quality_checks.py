"""
Data Quality Checks - Validates data integrity across all layers
Checks: completeness, consistency, validity, uniqueness
"""
import sys
import os
import json
import argparse

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'config'))

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, isnan, isnull, length, 
    row_number, desc, avg, current_timestamp, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType,
    BooleanType, TimestampType
)
from pyspark.sql.window import Window
import logging
from datetime import datetime

# Import our MinIO configuration
from spark_config import create_spark_session_with_minio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


SILVER_SCHEMA = StructType([
    StructField("title", StringType(), True),
    StructField("content", StringType(), True),
    StructField("author", StringType(), True),
    StructField("publication_date", TimestampType(), True),
    StructField("collection_date", TimestampType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("language", StringType(), True),
    StructField("word_count", LongType(), True),
    StructField("quality_check_passed", BooleanType(), True),
    StructField("processed_at", TimestampType(), True),
])


QUALITY_RESULTS_SCHEMA = StructType([
    StructField("table_name", StringType(), True),
    StructField("check_type", StringType(), True),
    StructField("check_name", StringType(), True),
    StructField("total_records", LongType(), True),
    StructField("failed_records", LongType(), True),
    StructField("pass_rate", DoubleType(), True),
    StructField("details", StringType(), True),
])


def create_quality_results_df(spark: SparkSession, results: list):
    """Create a JVM-backed DataFrame to avoid Python worker version mismatches."""
    columns = [
        lit(None).cast(field.dataType).alias(field.name)
        for field in QUALITY_RESULTS_SCHEMA.fields
    ]

    if not results:
        return spark.range(0).select(*columns)

    result_frames = [
        spark.range(1).select(
            lit(result["table_name"]).cast("string").alias("table_name"),
            lit(result["check_type"]).cast("string").alias("check_type"),
            lit(result["check_name"]).cast("string").alias("check_name"),
            lit(int(result["total_records"])).cast("long").alias("total_records"),
            lit(int(result["failed_records"])).cast("long").alias("failed_records"),
            lit(float(result["pass_rate"])).cast("double").alias("pass_rate"),
            lit(result["details"]).cast("string").alias("details"),
        )
        for result in results
    ]

    results_df = result_frames[0]
    for result_frame in result_frames[1:]:
        results_df = results_df.unionByName(result_frame)
    return results_df


def get_spark_session():
    """Initialize Spark session with MinIO configuration"""
    return create_spark_session_with_minio("quality-checks")


class DataQualityChecker:
    """Data quality validation framework"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.checks_results = []
    
    def check_completeness(self, df, table_name: str, critical_columns: list) -> dict:
        """Check for missing values in critical columns"""
        total_records = df.count()
        results = {
            "table_name": table_name,
            "check_type": "completeness",
            "check_name": f"Null values in {','.join(critical_columns)}",
            "total_records": total_records,
            "failed_records": 0,
            "pass_rate": 100.0,
            "details": {}
        }
        
        for col_name in critical_columns:
            if col_name in df.columns:
                null_count = df.filter(col(col_name).isNull()).count()
                results["details"][col_name] = {
                    "null_count": null_count,
                    "null_percentage": (null_count / total_records * 100) if total_records > 0 else 0
                }
                results["failed_records"] += null_count
        
        results["pass_rate"] = ((total_records - results["failed_records"]) / total_records * 100) if total_records > 0 else 0
        return results
    
    def check_validity(self, df, table_name: str) -> dict:
        """Check for valid values"""
        total_records = df.count()
        
        invalid_urls = 0
        if "url" in df.columns:
            invalid_urls = df.filter(~col("url").like("http%")).count()
        
        invalid_dates = 0
        if "publication_date" in df.columns:
            invalid_dates = df.filter(col("publication_date").isNull() | 
                                     (col("publication_date") > current_timestamp())).count()
        
        invalid_languages = 0
        if "language" in df.columns:
            valid_langs = ['en', 'fr', 'ar', 'es', 'de', 'zh', 'unknown']
            invalid_languages = df.filter(~col("language").isin(valid_langs)).count()
        
        total_invalid = invalid_urls + invalid_dates + invalid_languages
        
        return {
            "table_name": table_name,
            "check_type": "validity",
            "check_name": "Invalid values (URLs, dates, languages)",
            "total_records": total_records,
            "failed_records": total_invalid,
            "pass_rate": ((total_records - total_invalid) / total_records * 100) if total_records > 0 else 0,
            "details": {
                "invalid_urls": invalid_urls,
                "invalid_dates": invalid_dates,
                "invalid_languages": invalid_languages
            }
        }
    
    def check_uniqueness(self, df, table_name: str, unique_columns: list) -> dict:
        """Check for duplicate values"""
        total_records = df.count()
        results = {
            "table_name": table_name,
            "check_type": "uniqueness",
            "check_name": f"Duplicates in {','.join(unique_columns)}",
            "total_records": total_records,
            "failed_records": 0,
            "pass_rate": 100.0,
            "details": {}
        }
        
        for col_name in unique_columns:
            if col_name in df.columns:
                window_spec = Window.partitionBy(col_name).orderBy(desc(col_name))
                duplicates = df.withColumn("rn", row_number().over(window_spec)) \
                    .filter(col("rn") > 1).count()
                
                results["details"][col_name] = {
                    "duplicate_count": duplicates
                }
                results["failed_records"] += duplicates
        
        results["pass_rate"] = ((total_records - results["failed_records"]) / total_records * 100) if total_records > 0 else 0
        return results
    
    def check_consistency(self, df, table_name: str) -> dict:
        """Check for data consistency"""
        total_records = df.count()
        issues = 0
        
        # Word count consistency
        if "word_count" in df.columns and "content" in df.columns:
            issues += df.filter(col("word_count") < 0).count()
        
        # Quality score range
        if "quality_check_passed" in df.columns:
            issues += df.filter((col("quality_check_passed") != True) & (col("quality_check_passed") != False)).count()
        
        return {
            "table_name": table_name,
            "check_type": "consistency",
            "check_name": "Data consistency checks",
            "total_records": total_records,
            "failed_records": issues,
            "pass_rate": ((total_records - issues) / total_records * 100) if total_records > 0 else 0,
            "details": {}
        }


def run_quality_checks(spark, input_path: str, output_path: str):
    """Run all quality checks"""
    logger.info("Starting Data Quality Checks")
    
    try:
        # Read data
        spark.conf.set("spark.sql.files.ignoreMissingFiles", "true")
        df = spark.read \
            .schema(SILVER_SCHEMA) \
            .option("ignoreMissingFiles", "true") \
            .json(input_path)
        logger.info(f"Read {df.count()} records for quality checks")
        
        checker = DataQualityChecker(spark)
        
        # Run checks
        logger.info("Running completeness checks...")
        completeness = checker.check_completeness(
            df, 
            "fact_articles",
            ["title", "content", "url", "source", "publication_date"]
        )
        checker.checks_results.append(completeness)
        logger.info(f"Completeness: {completeness['pass_rate']:.1f}% passed")
        
        logger.info("Running validity checks...")
        validity = checker.check_validity(df, "fact_articles")
        checker.checks_results.append(validity)
        logger.info(f"Validity: {validity['pass_rate']:.1f}% passed")
        
        logger.info("Running uniqueness checks...")
        uniqueness = checker.check_uniqueness(df, "fact_articles", ["url"])
        checker.checks_results.append(uniqueness)
        logger.info(f"Uniqueness: {uniqueness['pass_rate']:.1f}% passed")
        
        logger.info("Running consistency checks...")
        consistency = checker.check_consistency(df, "fact_articles")
        checker.checks_results.append(consistency)
        logger.info(f"Consistency: {consistency['pass_rate']:.1f}% passed")
        
        # Calculate overall quality
        avg_pass_rate = sum([r['pass_rate'] for r in checker.checks_results]) / len(checker.checks_results)
        logger.info(f"Overall Data Quality Score: {avg_pass_rate:.1f}%")
        
        # Write results. Keep details as JSON so Spark does not need to infer
        # one nested schema from different quality-check result shapes.
        normalized_results = [
            {
                **result,
                "total_records": int(result["total_records"]),
                "failed_records": int(result["failed_records"]),
                "pass_rate": float(result["pass_rate"]),
                "details": json.dumps(result.get("details", {}), sort_keys=True),
            }
            for result in checker.checks_results
        ]
        results_df = create_quality_results_df(spark, normalized_results)
        results_df.coalesce(1).write \
            .mode("append") \
            .format("json") \
            .save(output_path)
        
        logger.info(f"Quality check results written to {output_path}")
        return checker.checks_results
        
    except Exception as e:
        logger.error(f"Error in quality checks: {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Quality Checks Spark ETL")
    parser.add_argument("input_path", nargs="?", default="s3a://silver/articles/", help="Silver source path")
    parser.add_argument("output_path", nargs="?", default="s3a://gold/quality_checks/", help="Quality checks target path")
    args = parser.parse_args()

    spark = get_spark_session()
    run_quality_checks(spark, args.input_path, args.output_path)
    spark.stop()
