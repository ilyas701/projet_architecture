"""
Unit tests for data quality framework
"""
import pytest
from spark.jobs.quality_checks import DataQualityChecker
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import sys
import os

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing"""
    spark = SparkSession.builder \
        .appName("test_quality") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    yield spark
    
    spark.stop()


class TestDataQualityChecker:
    """Test DataQualityChecker class"""
    
    def test_checker_initialization(self, spark):
        """Test DataQualityChecker initialization"""
        checker = DataQualityChecker(spark)
        
        assert checker.spark is not None
        assert checker.checks_results == []
    
    def test_completeness_all_valid(self, spark):
        """Test completeness check with all valid data"""
        schema = StructType([
            StructField("title", StringType(), False),
            StructField("content", StringType(), False),
            StructField("url", StringType(), False)
        ])
        
        data = [
            ("Title1", "Content1", "https://example1.com"),
            ("Title2", "Content2", "https://example2.com"),
            ("Title3", "Content3", "https://example3.com")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_completeness(df, "test_table", ["title", "content", "url"])
        
        assert result["pass_rate"] == 100.0
        assert result["failed_records"] == 0
    
    def test_completeness_with_nulls(self, spark):
        """Test completeness check with null values"""
        schema = StructType([
            StructField("title", StringType(), True),
            StructField("content", StringType(), True),
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("Title1", "Content1", "https://example1.com"),
            (None, "Content2", "https://example2.com"),
            ("Title3", None, "https://example3.com")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_completeness(df, "test_table", ["title", "content", "url"])
        
        assert result["pass_rate"] < 100.0
        assert result["failed_records"] == 2
    
    def test_validity_all_valid(self, spark):
        """Test validity check with all valid data"""
        schema = StructType([
            StructField("url", StringType(), True),
            StructField("language", StringType(), True)
        ])
        
        data = [
            ("https://example.com", "en"),
            ("https://example2.com", "fr"),
            ("https://example3.com", "ar")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_validity(df, "test_table")
        
        assert result["pass_rate"] == 100.0
        assert result["failed_records"] == 0
    
    def test_validity_invalid_urls(self, spark):
        """Test validity check with invalid URLs"""
        schema = StructType([
            StructField("url", StringType(), True),
            StructField("language", StringType(), True)
        ])
        
        data = [
            ("https://example.com", "en"),
            ("invalid-url", "en"),
            ("ftp://example.com", "en")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_validity(df, "test_table")
        
        assert result["pass_rate"] < 100.0
        assert result["failed_records"] > 0
    
    def test_validity_invalid_languages(self, spark):
        """Test validity check with invalid languages"""
        schema = StructType([
            StructField("url", StringType(), True),
            StructField("language", StringType(), True)
        ])
        
        data = [
            ("https://example.com", "en"),
            ("https://example2.com", "xx"),  # Invalid language
            ("https://example3.com", "invalid")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_validity(df, "test_table")
        
        assert result["pass_rate"] < 100.0
        assert result["failed_records"] > 0
    
    def test_uniqueness_no_duplicates(self, spark):
        """Test uniqueness check with no duplicates"""
        schema = StructType([
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("https://example.com",),
            ("https://example2.com",),
            ("https://example3.com",)
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_uniqueness(df, "test_table", ["url"])
        
        assert result["pass_rate"] == 100.0
        assert result["failed_records"] == 0
    
    def test_uniqueness_with_duplicates(self, spark):
        """Test uniqueness check with duplicates"""
        schema = StructType([
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("https://example.com",),
            ("https://example2.com",),
            ("https://example.com",),  # Duplicate
            ("https://example3.com",),
            ("https://example2.com",)  # Duplicate
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_uniqueness(df, "test_table", ["url"])
        
        assert result["pass_rate"] < 100.0
        assert result["failed_records"] == 2
    
    def test_consistency_all_valid(self, spark):
        """Test consistency check with all valid data"""
        schema = StructType([
            StructField("word_count", IntegerType(), True),
            StructField("quality_check_passed", StringType(), True)
        ])
        
        data = [
            (100, "True"),
            (150, "True"),
            (200, "False")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_consistency(df, "test_table")
        
        assert result["pass_rate"] == 100.0
        assert result["failed_records"] == 0
    
    def test_consistency_invalid_word_count(self, spark):
        """Test consistency check with invalid word count"""
        schema = StructType([
            StructField("word_count", IntegerType(), True),
            StructField("quality_check_passed", StringType(), True)
        ])
        
        data = [
            (100, "True"),
            (-5, "True"),  # Invalid: negative word count
            (150, "False")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_consistency(df, "test_table")
        
        assert result["pass_rate"] < 100.0
        assert result["failed_records"] > 0
    
    def test_overall_quality_calculation(self, spark):
        """Test overall quality score calculation"""
        schema = StructType([
            StructField("title", StringType(), True),
            StructField("content", StringType(), True),
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("Title1", "Content1", "https://example1.com"),
            (None, "Content2", "https://example2.com"),
            ("Title3", None, "https://example3.com")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        # Run all checks
        completeness = checker.check_completeness(df, "test_table", ["title", "content", "url"])
        checker.checks_results.append(completeness)
        
        validity = checker.check_validity(df, "test_table")
        checker.checks_results.append(validity)
        
        uniqueness = checker.check_uniqueness(df, "test_table", ["url"])
        checker.checks_results.append(uniqueness)
        
        consistency = checker.check_consistency(df, "test_table")
        checker.checks_results.append(consistency)
        
        # Calculate overall quality
        avg_pass_rate = sum([r['pass_rate'] for r in checker.checks_results]) / len(checker.checks_results)
        
        assert 0 <= avg_pass_rate <= 100
        assert len(checker.checks_results) == 4


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
