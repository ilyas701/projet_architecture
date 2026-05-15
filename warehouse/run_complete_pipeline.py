"""
Complete Pipeline Runner
Executes the full ETL pipeline: Bronze → Silver → Gold → Data Warehouse
Use this script after manually loading articles to MinIO Bronze bucket
"""
import os
import sys
import logging
import subprocess
from pathlib import Path

# Add paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'config'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'jobs'))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CompletePipelineRunner:
    """Execute the complete ETL pipeline"""

    def __init__(self):
        self.spark_jobs_path = os.path.join(os.path.dirname(__file__), '..', 'spark', 'jobs')
        self.warehouse_path = os.path.dirname(__file__)

    def run_spark_job(self, job_name, script_name, args=None):
        """Run a Spark job using Python directly"""
        try:
            script_path = os.path.join(self.spark_jobs_path, script_name)
            if not os.path.exists(script_path):
                logger.error(f"Script not found: {script_path}")
                return False

            cmd = ["python", script_path]
            if args:
                cmd.extend(args)

            logger.info(f"Running Spark job: {job_name}")
            logger.info(f"Command: {' '.join(cmd)}")

            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=3600
            )

            if result.returncode == 0:
                logger.info(f"✓ {job_name} completed successfully")
                logger.info(f"Output: {result.stdout[:500]}")
                return True
            else:
                logger.error(f"✗ {job_name} failed")
                logger.error(f"Error: {result.stderr}")
                return False

        except subprocess.TimeoutExpired:
            logger.error(f"✗ {job_name} timed out")
            return False
        except Exception as e:
            logger.error(f"✗ Error running {job_name}: {str(e)}")
            return False

    def run_python_script(self, script_name, description):
        """Run a Python script directly"""
        try:
            script_path = os.path.join(self.warehouse_path, script_name)
            if not os.path.exists(script_path):
                logger.error(f"Script not found: {script_path}")
                return False

            logger.info(f"Running: {description}")
            cmd = ["python", script_path]

            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=3600
            )

            if result.returncode == 0:
                logger.info(f"✓ {description} completed successfully")
                return True
            else:
                logger.error(f"✗ {description} failed")
                logger.error(f"Error: {result.stderr}")
                return False

        except Exception as e:
            logger.error(f"✗ Error running {description}: {str(e)}")
            return False

    def check_minio_data(self, bucket, path):
        """Check if data exists in MinIO bucket"""
        try:
            from minio import Minio
            from minio.error import S3Error

            minio_client = Minio(
                f"{os.getenv('MINIO_HOST', 'minio')}:{os.getenv('MINIO_PORT', 9000)}",
                access_key=os.getenv('MINIO_ROOT_USER', 'minioadmin'),
                secret_key=os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin'),
                secure=False,
            )

            objects = minio_client.list_objects(bucket, path, recursive=True)
            object_list = list(objects)
            
            if object_list:
                logger.info(f"Found {len(object_list)} objects in {bucket}/{path}")
                return True
            else:
                logger.warning(f"No objects found in {bucket}/{path}")
                return False

        except Exception as e:
            logger.error(f"Error checking MinIO: {str(e)}")
            return False

    def run_complete_pipeline(self):
        """Execute the complete ETL pipeline"""
        logger.info("=" * 80)
        logger.info("STARTING COMPLETE ETL PIPELINE")
        logger.info("=" * 80)

        # Step 1: Bronze to Silver (skip if no data)
        logger.info("\n" + "=" * 80)
        logger.info("STEP 1: Bronze → Silver Transformation")
        logger.info("=" * 80)
        success = self.run_spark_job(
            "bronze-to-silver",
            "bronze_to_silver.py",
            ["s3a://bronze/articles/", "s3a://silver/articles/"]
        )
        if not success:
            logger.warning("Bronze to Silver failed or no data, continuing to next step...")

        # Step 2: Silver to Gold
        logger.info("\n" + "=" * 80)
        logger.info("STEP 2: Silver → Gold Transformation")
        logger.info("=" * 80)
        success = self.run_spark_job(
            "silver-to-gold",
            "silver_to_gold.py",
            ["s3a://silver/articles/", "s3a://gold/"]
        )
        if not success:
            logger.error("Silver to Gold failed, stopping pipeline")
            return False

        # Step 3: Quality Checks
        logger.info("\n" + "=" * 80)
        logger.info("STEP 3: Quality Checks")
        logger.info("=" * 80)
        success = self.run_spark_job(
            "quality-checks",
            "quality_checks.py",
            ["s3a://silver/articles/", "s3a://gold/quality_checks/"]
        )
        if not success:
            logger.warning("Quality checks failed, but continuing...")

        # Step 4: Load to Data Warehouse
        logger.info("\n" + "=" * 80)
        logger.info("STEP 4: Load to PostgreSQL Data Warehouse")
        logger.info("=" * 80)
        success = self.run_python_script("load_dw.py", "Data Warehouse Load")
        if not success:
            logger.error("Data Warehouse load failed")
            return False

        logger.info("\n" + "=" * 80)
        logger.info("✓ COMPLETE ETL PIPELINE FINISHED SUCCESSFULLY")
        logger.info("=" * 80)
        logger.info("\nAll tables should now be populated:")
        logger.info("  - Dimension Tables: dim_source, dim_category, dim_language, dim_time")
        logger.info("  - Fact Table: fact_articles")
        logger.info("  - Analytics Tables: analytics_trending_topics, analytics_daily_stats, analytics_source_stats")
        logger.info("  - Quality Tables: quality_checks, data_lineage")
        logger.info("=" * 80)

        return True


def main():
    runner = CompletePipelineRunner()
    success = runner.run_complete_pipeline()
    
    if success:
        logger.info("Pipeline completed successfully")
        sys.exit(0)
    else:
        logger.error("Pipeline failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
