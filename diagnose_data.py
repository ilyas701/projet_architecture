#!/usr/bin/env python3
"""
Simple diagnostic to find where data stops in pipeline
"""
import subprocess
import sys

print("\n" + "="*80)
print("STEP 1: Check if DAG has run")
print("="*80)

cmd = "docker exec airflow airflow dags list-runs -d news_analytics_pipeline"
result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
if result.returncode == 0:
    lines = result.stdout.split('\n')[3:8]  # Skip headers
    print("DAG Runs:")
    for line in lines:
        print(line)
else:
    print("Error getting DAG runs")

print("\n" + "="*80)
print("STEP 2: Check MinIO buckets")
print("="*80)

cmd = """docker exec airflow python << 'EOF'
from minio import Minio
client = Minio('minio:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)

for bucket in ['bronze', 'silver', 'gold']:
    try:
        objects = list(client.list_objects(bucket, recursive=True))
        print(f"{bucket}: {len(objects)} objects", end="")
        if objects:
            print(f" (first: {objects[0].object_name})")
        else:
            print(" (EMPTY)")
    except Exception as e:
        print(f"{bucket}: ERROR - {str(e)}")
EOF
"""

result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
print(result.stdout if result.returncode == 0 else result.stderr)

print("\n" + "="*80)
print("STEP 3: Check PostgreSQL")
print("="*80)

cmd = """docker exec postgres psql -U admin -d news_dw -t << 'EOF'
SELECT 'fact_articles: ' || COUNT(*) FROM fact_articles;
SELECT 'dim_source: ' || COUNT(*) FROM dim_source;
SELECT 'dim_category: ' || COUNT(*) FROM dim_category;
SELECT 'analytics_daily_stats: ' || COUNT(*) FROM analytics_daily_stats;
EOF
"""

result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
print("Row counts:")
print(result.stdout if result.returncode == 0 else result.stderr)

print("\n" + "="*80)
print("STEP 4: Check Airflow task status")
print("="*80)

cmd = """docker exec airflow airflow tasks list news_analytics_pipeline 2>&1"""
result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
lines = result.stdout.split('\n') if result.returncode == 0 else result.stderr.split('\n')
print("Tasks:")
for line in lines[:15]:
    if line.strip():
        print(line)

print("\n" + "="*80)
print("DIAGNOSIS")
print("="*80)
print("""
Possible scenarios:

1. If MinIO buckets are EMPTY → Scraping/Kafka didn't work
   - Check: docker exec airflow airflow tasks logs news_analytics_pipeline scrape_hespress
   - Check: docker exec airflow airflow tasks logs news_analytics_pipeline kafka_to_bronze

2. If MinIO BRONZE is full, SILVER is EMPTY → Bronze→Silver failed
   - Check: docker exec airflow airflow tasks logs news_analytics_pipeline bronze_to_silver

3. If MinIO SILVER is full, PostgreSQL is EMPTY → Silver→PostgreSQL failed
   - Check: docker exec airflow airflow tasks logs news_analytics_pipeline load_data_warehouse

4. If PostgreSQL is FULL → Pipeline working! ✓

Next: Check the specific task logs above
""")
