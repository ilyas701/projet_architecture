#!/usr/bin/env bash
# Quick status check

echo "=== CHECKING SERVICES ==="
docker compose ps | grep -E "postgres|minio|spark|airflow"

echo ""
echo "=== CHECKING SPARK IN AIRFLOW ==="
docker exec airflow ls -la /opt/spark/bin/spark-submit 2>&1 | head -1

echo ""
echo "=== CHECKING DATA IN POSTGRESQL ==="
docker exec postgres psql -U admin -d news_dw -c "SELECT 'fact_articles: ' || COUNT(*) FROM fact_articles;" 2>&1 | tail -1
docker exec postgres psql -U admin -d news_dw -c "SELECT 'dim_source: ' || COUNT(*) FROM dim_source;" 2>&1 | tail -1
docker exec postgres psql -U admin -d news_dw -c "SELECT 'dim_category: ' || COUNT(*) FROM dim_category;" 2>&1 | tail -1

echo ""
echo "=== CHECKING DATA IN MINIO ==="
docker exec airflow python << 'EOF'
from minio import Minio
c = Minio('minio:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)
for b in ['bronze', 'silver', 'gold']:
    try:
        objs = list(c.list_objects(b, recursive=True))
        print(f"{b}: {len(objs)} objects")
    except:
        print(f"{b}: ERROR")
EOF

echo ""
echo "=== CHECKING DAG EXECUTION ==="
docker exec airflow airflow dag-processor --version 2>&1 | head -1 || echo "Cannot check DAG processor"

echo ""
echo "=== SUMMARY ==="
echo "If fact_articles is 0 but bronze/silver/gold are empty too:"
echo "  → Problem: Pipeline never ran or scraping failed"
echo "  → Solution: Check Airflow UI at http://localhost:8081"
echo ""
echo "If MinIO has data but PostgreSQL is empty:"
echo "  → Problem: Load to warehouse failed"
echo "  → Solution: Check load_data_warehouse logs"
