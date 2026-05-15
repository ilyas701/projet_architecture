#!/usr/bin/env python3
"""
Test script to debug load_dw.py issues
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'config'))

try:
    from spark_config import create_spark_session_with_minio
    print("✓ Imported spark_config successfully")
except Exception as e:
    print(f"✗ Failed to import spark_config: {e}")
    sys.exit(1)

try:
    spark = create_spark_session_with_minio("test-load-dw")
    print("✓ Spark session created successfully")
except Exception as e:
    print(f"✗ Failed to create Spark session: {e}")
    sys.exit(1)

try:
    # Try to read from silver
    df = spark.read \
        .option("recursiveFileLookup", "true") \
        .option("multiLine", "true") \
        .json("s3a://silver/articles/")
    count = df.count()
    print(f"✓ Read {count} articles from silver")
    if count > 0:
        print("Schema:")
        df.printSchema()
        print("Sample data:")
        df.show(1, truncate=False)
except Exception as e:
    print(f"✗ Failed to read from silver: {e}")
    sys.exit(1)

print("✓ All tests passed")