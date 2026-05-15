#!/usr/bin/env python3
"""
Pipeline diagnostic script
Checks MinIO, PostgreSQL, and Spark connectivity
"""
import sys
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def check_minio():
    """Check MinIO connectivity and buckets"""
    logger.info("=" * 80)
    logger.info("Checking MinIO...")
    logger.info("=" * 80)
    
    try:
        from minio import Minio
        
        client = Minio(
            "minio:9000",
            access_key="minioadmin",
            secret_key="minioadmin",
            secure=False
        )
        
        logger.info("✓ MinIO connected")
        
        # List buckets
        buckets = client.list_buckets()
        logger.info(f"✓ Found {len(list(buckets))} buckets")
        
        # Check specific buckets
        for bucket_name in ["bronze", "silver", "gold"]:
            try:
                objects = list(client.list_objects(bucket_name, recursive=True))
                logger.info(f"  • {bucket_name}: {len(objects)} objects")
                
                # Show first few objects
                for obj in objects[:3]:
                    logger.info(f"    - {obj.object_name}")
                    
            except Exception as e:
                logger.warning(f"  • {bucket_name}: {str(e)}")
        
        return True
        
    except Exception as e:
        logger.error(f"✗ MinIO check failed: {str(e)}")
        return False

def check_postgres():
    """Check PostgreSQL connectivity and schema"""
    logger.info("=" * 80)
    logger.info("Checking PostgreSQL...")
    logger.info("=" * 80)
    
    try:
        import psycopg2
        
        conn = psycopg2.connect(
            host="postgres",
            port=5432,
            user="admin",
            password="admin",
            database="news_dw"
        )
        
        logger.info("✓ PostgreSQL connected")
        
        # Check tables
        cursor = conn.cursor()
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        
        tables = [row[0] for row in cursor.fetchall()]
        logger.info(f"✓ Found {len(tables)} tables:")
        
        for table in sorted(tables):
            # Get row count
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            logger.info(f"  • {table}: {count} rows")
        
        conn.close()
        return True
        
    except Exception as e:
        logger.error(f"✗ PostgreSQL check failed: {str(e)}")
        return False

def check_spark():
    """Check Spark cluster connectivity"""
    logger.info("=" * 80)
    logger.info("Checking Spark Cluster...")
    logger.info("=" * 80)
    
    try:
        import socket
        
        # Check Spark master
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        result = sock.connect_ex(("spark-master", 7077))
        sock.close()
        
        if result == 0:
            logger.info("✓ Spark Master (7077) is reachable")
        else:
            logger.warning("⚠ Spark Master (7077) is not reachable")
        
        # Check Spark UI
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        result = sock.connect_ex(("spark-master", 8080))
        sock.close()
        
        if result == 0:
            logger.info("✓ Spark Web UI (8080) is reachable")
        else:
            logger.warning("⚠ Spark Web UI (8080) is not reachable")
        
        return True
        
    except Exception as e:
        logger.error(f"✗ Spark check failed: {str(e)}")
        return False

def main():
    """Run all checks"""
    logger.info("=" * 80)
    logger.info("PIPELINE DIAGNOSTIC")
    logger.info("=" * 80)
    
    results = {
        "MinIO": check_minio(),
        "PostgreSQL": check_postgres(),
        "Spark": check_spark()
    }
    
    logger.info("=" * 80)
    logger.info("SUMMARY")
    logger.info("=" * 80)
    
    for service, status in results.items():
        status_text = "✓ OK" if status else "✗ FAILED"
        logger.info(f"{service}: {status_text}")
    
    logger.info("=" * 80)
    
    return all(results.values())

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
