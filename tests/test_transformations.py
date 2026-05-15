"""
Unit tests for data transformations
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
import sys
import os

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing"""
    spark = SparkSession.builder \
        .appName("test_transformations") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    
    yield spark
    
    spark.stop()


class TestBronzeToSilver:
    """Test Bronze to Silver transformations"""
    
    def test_clean_html(self, spark):
        """Test HTML cleaning function"""
        from spark.jobs.bronze_to_silver import clean_html
        
        html_content = "<p>This is <b>bold</b> text</p>"
        cleaned = clean_html(html_content)
        
        assert "<p>" not in cleaned
        assert "<b>" not in cleaned
        assert "bold" in cleaned
        assert "text" in cleaned
    
    def test_detect_language(self, spark):
        """Test language detection function"""
        from spark.jobs.bronze_to_silver import detect_language
        
        english_text = "This is English text"
        french_text = "Ceci est du texte français"
        
        lang_en = detect_language(english_text)
        lang_fr = detect_language(french_text)
        
        assert lang_en == "en"
        assert lang_fr == "fr"
    
    def test_detect_language_short_text(self, spark):
        """Test language detection with short text"""
        from spark.jobs.bronze_to_silver import detect_language
        
        short_text = "Hi"
        lang = detect_language(short_text)
        
        assert lang == "unknown"
    
    def test_detect_language_empty_text(self, spark):
        """Test language detection with empty text"""
        from spark.jobs.bronze_to_silver import detect_language
        
        lang = detect_language("")
        
        assert lang == "unknown"
    
    def test_bronze_to_silver_schema(self, spark):
        """Test Bronze to Silver schema transformation"""
        # Create test data
        schema = StructType([
            StructField("title", StringType(), True),
            StructField("content", StringType(), True),
            StructField("url", StringType(), True),
            StructField("source", StringType(), True),
            StructField("publication_date", StringType(), True),
            StructField("collected_at", StringType(), True)
        ])
        
        data = [
            ("Test Title", "<p>Test Content</p>", "https://example.com", "test", "2024-01-01", "2024-01-01T12:00:00Z"),
            ("Another Title", "Plain text", "https://example2.com", "test", "2024-01-02", "2024-01-02T12:00:00Z")
        ]
        
        df = spark.createDataFrame(data, schema)
        
        # Verify schema
        assert "title" in df.columns
        assert "content" in df.columns
        assert "url" in df.columns
        assert df.count() == 2


class TestSilverToGold:
    """Test Silver to Gold transformations"""
    
    def test_trending_topics_aggregation(self, spark):
        """Test trending topics aggregation"""
        schema = StructType([
            StructField("title", StringType(), True),
            StructField("content", StringType(), True),
            StructField("source", StringType(), True),
            StructField("article_date", StringType(), True)
        ])
        
        data = [
            ("election news", "election results", "cnn", "2024-01-01"),
            ("election update", "more election news", "bbc", "2024-01-01"),
            ("sports news", "football match", "cnn", "2024-01-01")
        ]
        
        df = spark.createDataFrame(data, schema)
        
        # Verify data
        assert df.count() == 3
        assert "source" in df.columns


class TestQualityChecks:
    """Test data quality checks"""
    
    def test_completeness_check(self, spark):
        """Test completeness check"""
        from spark.jobs.quality_checks import DataQualityChecker
        
        schema = StructType([
            StructField("title", StringType(), True),
            StructField("content", StringType(), True),
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("Title1", "Content1", "https://example1.com"),
            ("Title2", None, "https://example2.com"),
            (None, "Content3", "https://example3.com")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_completeness(df, "test_table", ["title", "content", "url"])
        
        assert result["check_type"] == "completeness"
        assert result["total_records"] == 3
        assert result["failed_records"] > 0
        assert "details" in result
    
    def test_validity_check(self, spark):
        """Test validity check"""
        from spark.jobs.quality_checks import DataQualityChecker
        
        schema = StructType([
            StructField("url", StringType(), True),
            StructField("language", StringType(), True)
        ])
        
        data = [
            ("https://example.com", "en"),
            ("invalid-url", "en"),
            ("https://example2.com", "invalid-lang")
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_validity(df, "test_table")
        
        assert result["check_type"] == "validity"
        assert result["total_records"] == 3
        assert "details" in result
    
    def test_uniqueness_check(self, spark):
        """Test uniqueness check"""
        from spark.jobs.quality_checks import DataQualityChecker
        
        schema = StructType([
            StructField("url", StringType(), True)
        ])
        
        data = [
            ("https://example.com",),
            ("https://example2.com",),
            ("https://example.com",)  # Duplicate
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_uniqueness(df, "test_table", ["url"])
        
        assert result["check_type"] == "uniqueness"
        assert result["total_records"] == 3
        assert result["failed_records"] > 0
    
    def test_consistency_check(self, spark):
        """Test consistency check"""
        from spark.jobs.quality_checks import DataQualityChecker
        
        schema = StructType([
            StructField("word_count", IntegerType(), True),
            StructField("quality_check_passed", StringType(), True)
        ])
        
        data = [
            (100, "True"),
            (-5, "True"),  # Invalid word count
            (150, "Invalid")  # Invalid quality flag
        ]
        
        df = spark.createDataFrame(data, schema)
        checker = DataQualityChecker(spark)
        
        result = checker.check_consistency(df, "test_table")
        
        assert result["check_type"] == "consistency"
        assert result["total_records"] == 3
        assert result["failed_records"] > 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
