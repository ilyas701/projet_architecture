# Quick Diagnostic PowerShell Script

Write-Host "`n=== PIPELINE STATUS ===" -ForegroundColor Yellow

# Check if DAG exists
Write-Host "`n1. Checking if DAG exists..."
docker exec airflow airflow dags list 2>&1 | Select-String "news_analytics_pipeline" | ForEach-Object { Write-Host "   ✓ Found: $_" -ForegroundColor Green } | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host "   ✗ DAG not found" -ForegroundColor Red }

# Check PostgreSQL data
Write-Host "`n2. Checking PostgreSQL..."
$count = docker exec postgres psql -U admin -d news_dw -t -c "SELECT COUNT(*) FROM fact_articles;" 2>&1 | Select-String -Pattern "\d+"
Write-Host "   fact_articles: $count rows" -ForegroundColor $(if ($count -gt 0) { "Green" } else { "Red" })

# Check MinIO
Write-Host "`n3. Checking MinIO..."
docker exec airflow python << 'PYEOF'
from minio import Minio
c = Minio('minio:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)
for b in ['bronze', 'silver', 'gold']:
    try:
        count = len(list(c.list_objects(b, recursive=True)))
        status = "✓" if count > 0 else "✗"
        print(f"   {status} {b}: {count} objects")
    except:
        print(f"   ✗ {b}: ERROR")
PYEOF

# Check Spark
Write-Host "`n4. Checking Spark..."
docker exec airflow which spark-submit 2>&1 | ForEach-Object { Write-Host "   ✓ spark-submit: $_" -ForegroundColor Green } | Out-Null

Write-Host "`n=== NEXT STEPS ===" -ForegroundColor Yellow
Write-Host "
1. Go to http://localhost:8081 (Airflow UI)
2. Check if DAG 'news_analytics_pipeline' has runs
3. If no runs: Trigger manually
   docker exec airflow airflow dags trigger news_analytics_pipeline
4. Wait 5 minutes
5. Run this script again to check for data

Or see detailed debug: Open DEBUG_GUIDE.md
"
