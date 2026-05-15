"""
Spark Configuration for MinIO S3A Access
"""
from pyspark.sql import SparkSession


def create_spark_session_with_minio(app_name: str, master: str = None):
    """
    Create Spark session configured for MinIO S3A access
    
    Args:
        app_name: Application name for Spark
        master: Master URL (default: spark://spark-master:7077)
    
    Returns:
        SparkSession configured for MinIO
    """
    
    if master is None:
        master = "spark://spark-master:7077"
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config("spark.jars.packages", 
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.261,"
                "org.postgresql:postgresql:42.6.0") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.pyspark.python", "python3") \
        .config("spark.pyspark.driver.python", "python3") \
        .config("spark.executorEnv.PYSPARK_PYTHON", "python3") \
        .getOrCreate()
    
    return spark


if __name__ == "__main__":
    spark = create_spark_session_with_minio("test-minio-access")
    print("✓ Spark session created successfully with MinIO support")
    print(f"✓ Spark version: {spark.version}")
    print(f"✓ S3A endpoint: http://minio:9000")
