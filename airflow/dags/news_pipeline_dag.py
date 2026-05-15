"""
News Analytics Pipeline DAG
Complete ETL pipeline: Scraping → Bronze → Silver → Gold → Data Warehouse
"""
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging
import os
import sys

# Add scrapers and spark jobs to path
sys.path.insert(0, '/opt/airflow/scrapers')
sys.path.insert(0, '/opt/spark/jobs')

logger = logging.getLogger(__name__)

# Import Spark job functions
from spark_job_wrapper import run_bronze_to_silver, run_silver_to_gold, run_quality_checks

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}


def dummy_bronze_to_silver(**context):
    """Airflow task wrapper for Bronze to Silver Spark job"""
    return run_bronze_to_silver(**context)


def dummy_silver_to_gold(**context):
    """Airflow task wrapper for Silver to Gold Spark job"""
    return run_silver_to_gold(**context)


def dummy_quality_checks(**context):
    """Airflow task wrapper for Quality Checks Spark job"""
    return run_quality_checks(**context)


def consume_kafka_to_bronze(**context):
    """Consume scraper messages from Kafka and store them in MinIO Bronze."""
    import logging
    logger = logging.getLogger(__name__)
    
    from src.consumer import NewsConsumer

    logger.info("=" * 80)
    logger.info("Starting Kafka to Bronze consumption")
    logger.info("=" * 80)

    run_id = context["run_id"].replace(":", "_").replace("+", "_")
    consumer = NewsConsumer(group_id=f"bronze-layer-{run_id}")

    try:
        consumer.consume_and_store(max_messages=1000)
        logger.info("✓ Kafka to Bronze: Data consumed and stored successfully")
        logger.info("=" * 80)
        return "kafka_to_bronze_completed"
    except Exception as e:
        logger.error(f"✗ Kafka to Bronze failed: {str(e)}")
        raise


def load_to_warehouse(**context):
    """Load data to PostgreSQL Data Warehouse from MinIO Silver/Gold layers"""
    import sys
    import os

    logger.info("=" * 80)
    logger.info("Loading data to PostgreSQL Data Warehouse")
    logger.info("=" * 80)

    # Import Spark job submission function
    from spark_job_wrapper import submit_spark_job

    # Path to the load_dw.py script
    load_script = "/opt/warehouse/load_dw.py"

    if not os.path.exists(load_script):
        raise FileNotFoundError(f"Load script not found: {load_script}")

    # Set environment variables for the Spark job
    env = os.environ.copy()
    env['POSTGRES_HOST'] = 'postgres'
    env['POSTGRES_PORT'] = '5432'
    env['POSTGRES_USER'] = 'admin'
    env['POSTGRES_PASSWORD'] = 'admin'
    env['POSTGRES_DB'] = 'news_dw'
    env['MINIO_HOST'] = 'minio'
    env['MINIO_PORT'] = '9000'
    env['MINIO_ROOT_USER'] = 'minioadmin'
    env['MINIO_ROOT_PASSWORD'] = 'minioadmin'
    env['MINIO_BUCKET_BRONZE'] = 'bronze'
    env['MINIO_BUCKET_SILVER'] = 'silver'
    env['MINIO_BUCKET_GOLD'] = 'gold'

    # Update current environment with these variables
    os.environ.update(env)

    try:
        # Submit the load_dw.py script as a Spark job
        success = submit_spark_job("load-data-warehouse", load_script, [])

        if not success:
            raise Exception("Data warehouse load Spark job failed")

        logger.info("✓ Data Warehouse: Data loaded successfully")
        logger.info("=" * 80)
        return "warehouse_loaded"

    except Exception as e:
        logger.error(f"Data warehouse load failed: {str(e)}")
        raise


with DAG(
    dag_id="news_analytics_pipeline",
    default_args=default_args,
    schedule_interval="@hourly",
    catchup=False,
    description="Complete ETL pipeline for news analytics",
    tags=['news', 'etl', 'bigdata']
) as dag:

    # ============================================
    # TASK 1: Scraping - All Sources
    # ============================================
    scrape_hespress = BashOperator(
        task_id="scrape_hespress",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.hespress_scraper import HespressScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = HespressScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_cnn = BashOperator(
        task_id="scrape_cnn",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.cnn_scraper import CNNScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = CNNScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_bbc = BashOperator(
        task_id="scrape_bbc",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.bbc_scraper import BBCScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = BBCScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_reuters = BashOperator(
        task_id="scrape_reuters",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.reuters_scraper import ReutersScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = ReutersScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_aljazeera = BashOperator(
        task_id="scrape_aljazeera",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.aljazeera_scraper import AlJazeeraScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = AlJazeeraScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_akhbarona = BashOperator(
        task_id="scrape_akhbarona",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.akhbarona_scraper import AkhbaronaScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = AkhbaronaScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_lakome = BashOperator(
        task_id="scrape_lakome",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.lakome_scraper import LakomeScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = LakomeScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    scrape_barlamane = BashOperator(
        task_id="scrape_barlamane",
        bash_command="cd /opt/airflow/scrapers && python -c "
                     "\"from src.barlamane_scraper import BarlamaneScraper; "
                     "from src.producer import produce_articles; "
                     "scraper = BarlamaneScraper(); articles = scraper.scrape(); produce_articles(articles)\""
    )

    # ============================================
    # TASK 2: Kafka to Bronze (Python)
    # ============================================
    kafka_to_bronze = PythonOperator(
        task_id="kafka_to_bronze",
        python_callable=consume_kafka_to_bronze,
        retries=1
    )

    # ============================================
    # TASK 3: Bronze to Silver (Python - Simplified)
    # ============================================
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=dummy_bronze_to_silver,
        retries=1
    )

    # ============================================
    # TASK 4: Silver to Gold (Python - Simplified)
    # ============================================
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=dummy_silver_to_gold,
        retries=1
    )

    # ============================================
    # TASK 5: Quality Checks (Python - Simplified)
    # ============================================
    quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=dummy_quality_checks,
        retries=1
    )

    # ============================================
    # TASK 6: Load to Data Warehouse (Python)
    # ============================================
    load_dw = PythonOperator(
        task_id="load_data_warehouse",
        python_callable=load_to_warehouse,
        retries=1
    )

    # ============================================
    # TASK 6.5: Initialize PostgreSQL Schema (Python)
    # ============================================
    def init_postgres_schema_func(**context):
        """Initialize PostgreSQL schema"""
        import sys
        import os
        logger.info("Initializing PostgreSQL schema")
        
        # Add warehouse to path
        sys.path.insert(0, '/opt/warehouse')
        
        # Import and run schema initialization
        from init_postgres_schema import init_schema
        success = init_schema()
        
        if not success:
            raise Exception("PostgreSQL schema initialization failed")
        
        logger.info("✓ PostgreSQL schema initialized successfully")
        return "schema_initialized"
    
    init_postgres_schema = PythonOperator(
        task_id="init_postgres_schema",
        python_callable=init_postgres_schema_func,
        retries=0
    )

    # ============================================
    # TASK 7: Update Superset Cache
    # ============================================
    refresh_superset = BashOperator(
        task_id="refresh_superset",
        bash_command="echo 'Superset refresh triggered - charts will auto-update'"
    )

    # ============================================
    # DEPENDENCIES
    # ============================================
    # All scrapers run in parallel
    [scrape_hespress, scrape_cnn, scrape_bbc, scrape_reuters,
     scrape_aljazeera, scrape_akhbarona, scrape_lakome, scrape_barlamane] >> kafka_to_bronze

    # Sequential pipeline with schema initialization before load
    kafka_to_bronze >> bronze_to_silver >> silver_to_gold >> quality_checks >> init_postgres_schema >> load_dw >> refresh_superset
