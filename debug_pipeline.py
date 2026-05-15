#!/usr/bin/env python3
"""
Debug script to check why data is not loading into PostgreSQL
"""
import subprocess
import json
import sys

def run_docker_cmd(cmd):
    """Run a Docker command and return output"""
    try:
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=10)
        return result.stdout.strip(), result.stderr.strip(), result.returncode
    except subprocess.TimeoutExpired:
        return "", "Timeout", -1

def check_minio():
    """Check MinIO buckets and object counts"""
    print("\n" + "=" * 80)
    print("CHECKING MinIO")
    print("=" * 80)
    
    cmd = '''docker exec airflow python -c "
from minio import Minio

client = Minio('minio:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)

for bucket in ['bronze', 'silver', 'gold']:
    try:
        objects = list(client.list_objects(bucket, recursive=True))
        print(f'{bucket}: {len(objects)} objects')
    except:
        print(f'{bucket}: ERROR')
"'''
    
    stdout, stderr, code = run_docker_cmd(cmd)
    print(stdout if stdout else stderr)
    return code == 0

def check_postgres():
    """Check PostgreSQL tables and row counts"""
    print("\n" + "=" * 80)
    print("CHECKING PostgreSQL")
    print("=" * 80)
    
    cmd = r'''docker exec postgres psql -U admin -d news_dw -c "
SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name;
"'''
    
    stdout, stderr, code = run_docker_cmd(cmd)
    print("Tables in PostgreSQL:")
    print(stdout if stdout else stderr)
    
    # Check row counts
    cmd = r'''docker exec postgres psql -U admin -d news_dw -t -c "
SELECT table_name, (SELECT COUNT(*) FROM information_schema.tables) FROM information_schema.tables WHERE table_schema='public' LIMIT 1;
" 2>&1'''
    
    # Just check specific tables
    for table in ['fact_articles', 'dim_source', 'dim_category']:
        cmd = f'''docker exec postgres psql -U admin -d news_dw -t -c "SELECT COUNT(*) FROM {table};" 2>&1'''
        stdout, stderr, code = run_docker_cmd(cmd)
        count = stdout.strip() if stdout else "ERROR"
        print(f"  {table}: {count} rows")
    
    return code == 0

def check_airflow_logs():
    """Check Airflow DAG logs for errors"""
    print("\n" + "=" * 80)
    print("CHECKING Airflow Logs")
    print("=" * 80)
    
    # Get last DAG run (Airflow 2.9 syntax)
    cmd = '''docker exec airflow airflow dags list-runs -d news_analytics_pipeline 2>&1'''
    stdout, stderr, code = run_docker_cmd(cmd)
    print("Last DAG runs:")
    lines = stdout.split('\n') if stdout else stderr.split('\n')
    for line in lines[:5]:
        print(line)
    
    # Get load_data_warehouse logs
    cmd = '''docker exec airflow airflow tasks logs news_analytics_pipeline load_data_warehouse 2>&1'''
    stdout, stderr, code = run_docker_cmd(cmd)
    print("\nload_data_warehouse logs:")
    if stdout:
        lines = stdout.split('\n')
        print('\n'.join(lines[-50:]))  # Last 50 lines
    else:
        print(stderr)

def check_spark():
    """Check if spark-submit is available"""
    print("\n" + "=" * 80)
    print("CHECKING Spark")
    print("=" * 80)
    
    cmd = '''docker exec airflow which spark-submit'''
    stdout, stderr, code = run_docker_cmd(cmd)
    print(f"spark-submit location: {stdout if code == 0 else 'NOT FOUND'}")
    
    cmd = '''docker exec airflow spark-submit --version 2>&1 | head -5'''
    stdout, stderr, code = run_docker_cmd(cmd)
    print(f"Spark version: {stdout if code == 0 else 'ERROR'}")

def main():
    print("\n🔍 PIPELINE DEBUG - Checking data flow...")
    
    check_spark()
    check_minio()
    check_postgres()
    check_airflow_logs()
    
    print("\n" + "=" * 80)
    print("ANALYSIS")
    print("=" * 80)
    print("""
If you see:
1. Bronze/Silver/Gold buckets EMPTY → Problem is in scraping or Bronze→Silver
2. Bronze has data, Silver EMPTY → Problem is in Bronze→Silver transformation
3. Silver has data, PostgreSQL EMPTY → Problem is in Silver→PostgreSQL load
4. PostgreSQL has data → Pipeline working! ✓

Next step: Check specific task logs in Airflow UI or use:
docker exec airflow airflow tasks logs <dag_id> <task_id>
""")

if __name__ == "__main__":
    main()
