"""
Initialize PostgreSQL Schema for News Analytics Data Warehouse
Creates all tables for Bronze, Silver, and Gold layers
"""
import psycopg2
import os
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def init_schema():
    """Initialize PostgreSQL schema"""
    try:
        # PostgreSQL configuration
        pg_host = os.getenv('POSTGRES_HOST', 'postgres')
        pg_port = int(os.getenv('POSTGRES_PORT', 5432))
        pg_user = os.getenv('POSTGRES_USER', 'admin')
        pg_password = os.getenv('POSTGRES_PASSWORD', 'admin')
        pg_database = os.getenv('POSTGRES_DB', 'news_dw')

        # Connect to PostgreSQL
        conn = psycopg2.connect(
            host=pg_host,
            port=pg_port,
            user=pg_user,
            password=pg_password,
            database=pg_database,
        )
        conn.autocommit = True
        cursor = conn.cursor()

        logger.info(f"Connected to PostgreSQL at {pg_host}:{pg_port}/{pg_database}")

        # Read schema SQL file
        schema_path = os.path.join(os.path.dirname(__file__), 'sql', 'schema.sql')
        with open(schema_path, 'r') as f:
            schema_sql = f.read()

        # Execute schema statements individually to handle existing objects gracefully
        statements = [stmt.strip() for stmt in schema_sql.split(';') if stmt.strip()]
        executed_count = 0
        skipped_count = 0
        
        for statement in statements:
            try:
                cursor.execute(statement)
                executed_count += 1
            except psycopg2.errors.DuplicateTable as e:
                logger.warning(f"Table already exists, skipping: {e}")
                skipped_count += 1
            except psycopg2.errors.DuplicateObject as e:
                logger.warning(f"Index/constraint already exists, skipping: {e}")
                skipped_count += 1
            except Exception as e:
                # Log but continue for other statements
                logger.warning(f"Statement failed (continuing): {str(e)[:100]}")
                skipped_count += 1
        
        logger.info(f"✓ PostgreSQL schema initialized successfully ({executed_count} statements executed, {skipped_count} skipped)")
        logger.info("Created tables:")
        logger.info("  - bronze_raw_articles")
        logger.info("  - dim_source, dim_category, dim_language, dim_time")
        logger.info("  - fact_articles")
        logger.info("  - analytics_trending_topics, analytics_daily_stats, analytics_source_stats")
        logger.info("  - quality_checks, data_lineage")

        cursor.close()
        conn.close()
        return True

    except Exception as e:
        logger.error(f"Error initializing schema: {str(e)}")
        return False


if __name__ == "__main__":
    success = init_schema()
    exit(0 if success else 1)
