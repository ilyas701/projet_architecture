"""
Load Gold Layer Data to PostgreSQL Data Warehouse
Reads from MinIO Gold layer and loads to PostgreSQL dimensional model
"""
import os
import sys
import json
import logging
import traceback
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    lower,
    trim,
    to_timestamp,
    coalesce,
    to_date,
    count,
    avg,
    when,
    desc,
    split,
    explode,
    length,
    expr,
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType
import psycopg2
from psycopg2.extras import execute_batch
from datetime import timedelta

BRONZE_SCHEMA = StructType([
    StructField("title", StringType(), True),
    StructField("content", StringType(), True),
    StructField("author", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("publication_date", StringType(), True),
    StructField("collected_at", StringType(), True)
])

SILVER_SCHEMA = StructType([
    StructField("title", StringType(), True),
    StructField("content", StringType(), True),
    StructField("author", StringType(), True),
    StructField("publication_date", StringType(), True),
    StructField("collection_date", StringType(), True),
    StructField("url", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("language", StringType(), True),
    StructField("word_count", IntegerType(), True),
    StructField("quality_check_passed", BooleanType(), True),
    StructField("processed_at", StringType(), True)
])
from minio import Minio
from minio.error import S3Error

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'spark', 'config'))
from spark_config import create_spark_session_with_minio

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataWarehouseLoader:
    """Load Gold layer data to PostgreSQL Data Warehouse"""

    def __init__(self):
        # PostgreSQL configuration
        self.pg_host = os.getenv('POSTGRES_HOST', 'postgres')
        self.pg_port = int(os.getenv('POSTGRES_PORT', 5432))
        self.pg_user = os.getenv('POSTGRES_USER', 'admin')
        self.pg_password = os.getenv('POSTGRES_PASSWORD', 'admin')
        self.pg_database = os.getenv('POSTGRES_DB', 'news_dw')

        # MinIO configuration
        self.minio_host = os.getenv('MINIO_HOST', 'minio')
        self.minio_port = int(os.getenv('MINIO_PORT', 9000))
        self.minio_access_key = os.getenv('MINIO_ROOT_USER', 'minioadmin')
        self.minio_secret_key = os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin')
        self.minio_bucket_bronze = os.getenv('MINIO_BUCKET_BRONZE', 'bronze')
        self.minio_bucket_silver = os.getenv('MINIO_BUCKET_SILVER', 'silver')
        self.minio_bucket_gold = os.getenv('MINIO_BUCKET_GOLD', 'gold')

        # Initialize connections
        self.pg_conn = None
        self.spark = None
        self.minio_client = None

    def connect_postgres(self):
        """Connect to PostgreSQL"""
        try:
            self.pg_conn = psycopg2.connect(
                host=self.pg_host,
                port=self.pg_port,
                user=self.pg_user,
                password=self.pg_password,
                database=self.pg_database,
            )
            logger.info(f"Connected to PostgreSQL at {self.pg_host}:{self.pg_port}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {str(e)}")
            return False

    def connect_spark(self):
        """Initialize Spark session with MinIO support"""
        try:
            self.spark = create_spark_session_with_minio("load-dw")
            self.spark.conf.set("spark.sql.shuffle.partitions", "4")
            self.spark.conf.set("spark.sql.files.ignoreMissingFiles", "true")
            logger.info("Spark session initialized")
            return True
        except Exception as e:
            logger.error(f"Failed to initialize Spark: {str(e)}")
            return False

    def connect_minio(self):
        """Connect to MinIO"""
        try:
            self.minio_client = Minio(
                f"{self.minio_host}:{self.minio_port}",
                access_key=self.minio_access_key,
                secret_key=self.minio_secret_key,
                secure=False,
            )
            logger.info(f"Connected to MinIO at {self.minio_host}:{self.minio_port}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to MinIO: {str(e)}")
            return False

    def _execute_sql(self, query, params=None):
        with self.pg_conn.cursor() as cursor:
            cursor.execute(query, params or ())
        self.pg_conn.commit()

    def _upsert_dim_values(self, table_name, key_column, values):
        values_to_insert = sorted({str(value).strip() for value in values if value and str(value).strip()})
        if not values_to_insert:
            return 0

        sql = f"INSERT INTO {table_name} ({key_column}) VALUES (%s) ON CONFLICT ({key_column}) DO NOTHING"
        try:
            with self.pg_conn.cursor() as cursor:
                execute_batch(cursor, sql, [(value,) for value in values_to_insert])
            self.pg_conn.commit()
            logger.info(f"Upserted {len(values_to_insert)} values into {table_name}")
            return len(values_to_insert)
        except Exception as e:
            logger.error(f"Error upserting values into {table_name}: {str(e)}")
            self.pg_conn.rollback()
            return 0

    def _read_jdbc_table(self, table_name):
        jdbc_url = f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_database}"
        return self.spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", table_name) \
            .option("user", self.pg_user) \
            .option("password", self.pg_password) \
            .option("driver", "org.postgresql.Driver") \
            .load()

    def _write_jdbc_table(self, df, dbtable, mode="append"):
        jdbc_url = f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_database}"
        df.write.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", dbtable) \
            .option("user", self.pg_user) \
            .option("password", self.pg_password) \
            .option("driver", "org.postgresql.Driver") \
            .mode(mode) \
            .save()

    def get_max_collection_date(self):
        """Get the maximum collection_date from fact_articles table"""
        try:
            with self.pg_conn.cursor() as cursor:
                # Check if table exists
                cursor.execute("""
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_name = 'fact_articles'
                    )
                """)
                if cursor.fetchone()[0]:
                    cursor.execute("SELECT MAX(collection_date) FROM fact_articles")
                    result = cursor.fetchone()
                    if result and result[0]:
                        return result[0]
        except Exception as e:
            logger.warning(f"Could not get max collection_date from fact_articles: {e}")
            self.pg_conn.rollback()
        return None

    def _build_source_dim(self):
        dim_source = self._read_jdbc_table("dim_source")
        return dim_source.withColumn("source_norm", lower(trim(col("source_name"))))

    def _build_category_dim(self):
        dim_category = self._read_jdbc_table("dim_category")
        return dim_category.withColumn("category_norm", lower(trim(col("category_name"))))

    def _build_language_dim(self):
        dim_language = self._read_jdbc_table("dim_language")
        return dim_language.withColumn("language_norm", lower(trim(col("language_code"))))

    def _build_time_dim(self):
        dim_time = self._read_jdbc_table("dim_time")
        return dim_time.withColumn("date_norm", col("date"))

    def populate_dim_time(self, df):
        """Populate dim_time table with dates from articles"""
        try:
            dates = df.select(to_date(col("publication_date")).alias("date")).distinct().collect()
            date_values = [row.date for row in dates if row.date]
            
            if not date_values:
                logger.warning("No dates found to populate dim_time")
                return 0

            inserted_count = 0
            for date_val in date_values:
                query = """
                    INSERT INTO dim_time (date, year, month, day, week, day_of_week, is_weekend)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (date) DO NOTHING
                """
                year = date_val.year
                month = date_val.month
                day = date_val.day
                week = date_val.isocalendar()[1]
                day_of_week = date_val.strftime("%A")
                is_weekend = date_val.weekday() >= 5
                
                with self.pg_conn.cursor() as cursor:
                    cursor.execute(query, (date_val, year, month, day, week, day_of_week, is_weekend))
                inserted_count += 1
            
            self.pg_conn.commit()
            logger.info(f"Populated dim_time with {inserted_count} dates")
            return inserted_count

        except Exception as e:
            logger.error(f"Error populating dim_time: {str(e)}")
            self.pg_conn.rollback()
            return 0

    def generate_gold_layer(self):
        """Generate Gold layer analytics from Silver data"""
        try:
            silver_path = f"s3a://{self.minio_bucket_silver}/articles/"
            logger.info(f"Reading Silver data from: {silver_path}")

            max_date = self.get_max_collection_date()
            reader = self.spark.read.schema(SILVER_SCHEMA) \
                .option("recursiveFileLookup", "true") \
                .option("multiLine", "false")
                
            if max_date:
                modified_after = (max_date - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")
                logger.info(f"Optimization: Using modifiedAfter={modified_after} to skip reading old files")
                reader = reader.option("modifiedAfter", modified_after)

            df = reader.json(silver_path)

            if max_date:
                logger.info(f"Incremental generation: filtering Silver data > {max_date}")
                df = df.filter(to_timestamp(col("collection_date")) > lit(max_date))

            df.cache()
            silver_count = df.count()
            logger.info(f"Read {silver_count} new articles from Silver layer for Gold generation")
            if silver_count == 0:
                logger.warning("No new articles found in Silver layer, skipping Gold generation")
                return 0

            # Create date column for grouping
            df = df.withColumn("article_date", to_date(col("publication_date")))

            # 1. TRENDING TOPICS
            logger.info("Generating trending topics...")
            keywords_df = df.select(
                col("article_date"),
                col("source"),
                split(lower(col("title")), "\\s+").alias("title_words"),
                split(lower(col("content")), "\\s+").alias("content_words")
            )

            keywords_df = keywords_df \
                .withColumn("keyword", explode(col("title_words"))) \
                .filter(length(col("keyword")) > 3)

            trending_topics = keywords_df.groupBy("article_date", "source", "keyword") \
                .agg(count("*").alias("frequency")) \
                .withColumn("trend_score", col("frequency") / 100.0) \
                .orderBy(desc("frequency"))

            gold_path = f"s3a://{self.minio_bucket_gold}/trending_topics/"
            trending_topics.coalesce(1).write.mode("overwrite").format("json").save(gold_path)
            logger.info("Wrote trending topics to Gold layer")

            # 2. DAILY STATISTICS
            logger.info("Generating daily statistics...")
            daily_stats = df.groupBy("article_date", "source", "category") \
                .agg(
                    count("*").alias("article_count"),
                    avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count"),
                    avg(when(col("quality_check_passed") == True, 1).otherwise(0)).cast("decimal(3,2)").alias("quality_avg")
                )

            gold_path = f"s3a://{self.minio_bucket_gold}/daily_stats/"
            daily_stats.coalesce(1).write.mode("overwrite").format("json").save(gold_path)
            logger.info("Wrote daily statistics to Gold layer")

            # 3. SOURCE STATISTICS
            logger.info("Generating source statistics...")
            source_stats = df.groupBy("source") \
                .agg(
                    count("*").alias("total_articles"),
                    avg(col("word_count")).cast("decimal(8,2)").alias("avg_word_count"),
                    max(col("publication_date")).alias("last_article_date"),
                    count(when(col("quality_check_passed") == True, 1)).alias("quality_articles")
                ) \
                .withColumn("quality_score",
                           (col("quality_articles") / col("total_articles") * 100).cast("decimal(5,2)")) \
                .withColumn("active_status",
                           when(to_timestamp(col("last_article_date")) > expr("current_timestamp() - INTERVAL 7 DAYS"), "Active")
                           .otherwise("Inactive"))

            gold_path = f"s3a://{self.minio_bucket_gold}/source_stats/"
            source_stats.coalesce(1).write.mode("overwrite").format("json").save(gold_path)
            logger.info("Wrote source statistics to Gold layer")

            # 4. QUALITY CHECKS
            logger.info("Generating quality checks...")
            quality_df = df.agg(
                count("*").alias("total_records"),
                count(when(col("quality_check_passed") == True, 1)).alias("passed_records"),
                count(when(col("quality_check_passed") == False, 1)).alias("failed_records")
            ) \
                .withColumn("pass_rate", (col("passed_records") / col("total_records") * 100).cast("decimal(5,2)")) \
                .withColumn("check_timestamp", current_timestamp()) \
                .withColumn("table_name", lit("fact_articles")) \
                .withColumn("check_type", lit("data_quality"))

            gold_path = f"s3a://{self.minio_bucket_gold}/quality_checks/"
            quality_df.coalesce(1).write.mode("overwrite").format("json").save(gold_path)
            logger.info(f"Wrote quality checks to Gold layer")

            return silver_count

        except Exception as e:
            logger.error(f"Error generating Gold layer: {str(e)}")
            logger.error(traceback.format_exc())
            return 0

    def load_fact_articles(self):
        """Load articles from Silver to PostgreSQL fact_articles table"""
        try:
            silver_path = f"s3a://{self.minio_bucket_silver}/articles/"
            logger.info(f"Loading articles from Silver path: {silver_path}")

            max_date = self.get_max_collection_date()
            reader = self.spark.read.schema(SILVER_SCHEMA) \
                .option("recursiveFileLookup", "true") \
                .option("multiLine", "false")

            if max_date:
                modified_after = (max_date - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")
                reader = reader.option("modifiedAfter", modified_after)

            df = reader.json(silver_path)

            if max_date:
                logger.info(f"Incremental load: filtering Silver data > {max_date}")
                df = df.filter(to_timestamp(col("collection_date")) > lit(max_date))

            df.cache()
            initial_count = df.count()
            logger.info(f"Read {initial_count} new articles from Silver layer for fact_articles")
            if initial_count == 0:
                logger.warning("No new articles found in Silver layer")
                return 0

            df.show(1, truncate=False)
            df.printSchema()

            # Ensure dimension values exist before writing fact table
            source_values = [row.source for row in df.select("source").distinct().collect() if row.source]
            category_values = [row.category for row in df.select("category").distinct().collect() if row.category]
            language_values = [row.language or "unknown" for row in df.select("language").distinct().collect()]

            self._upsert_dim_values("dim_source", "source_name", source_values)
            self._upsert_dim_values("dim_category", "category_name", category_values)
            self._upsert_dim_values("dim_language", "language_code", [str(x).lower() for x in language_values])

            # Populate dim_time with dates from articles
            self.populate_dim_time(df)

            source_dim = self._build_source_dim().select("source_id", "source_norm")
            category_dim = self._build_category_dim().select("category_id", "category_norm")
            language_dim = self._build_language_dim().select("language_id", "language_norm")

            df_norm = df.withColumn("source_norm", lower(trim(col("source")))) \
                .withColumn("category_norm", lower(trim(col("category")))) \
                .withColumn("language_norm", lower(trim(coalesce(col("language"), lit("unknown"))))) \
                .withColumn("publication_date", to_timestamp(col("publication_date"))) \
                .withColumn("collection_date", to_timestamp(col("collection_date")))

            df_fact = df_norm.join(source_dim, on="source_norm", how="left") \
                .join(category_dim, on="category_norm", how="left") \
                .join(language_dim, on="language_norm", how="left") \
                .select(
                    col("title"),
                    col("content"),
                    col("author"),
                    col("url"),
                    col("source_id"),
                    col("category_id"),
                    col("language_id"),
                    col("publication_date"),
                    col("collection_date"),
                    col("word_count"),
                    lit(False).alias("is_duplicate"),
                    lit(1.0).alias("quality_score"),
                    lit("spark_pipeline").alias("data_source"),
                    current_timestamp().alias("created_at"),
                    current_timestamp().alias("updated_at"),
                ).dropDuplicates(["url"])

            logger.info("Prepared fact_articles DataFrame for PostgreSQL")
            df_fact.show(5, truncate=False)
            
            # Incremental load: Only insert articles whose URL is not already in fact_articles
            try:
                existing_urls_df = self._read_jdbc_table("fact_articles").select("url")
                df_new_fact = df_fact.join(existing_urls_df, on="url", how="left_anti")
                logger.info(f"Filtered out existing articles. New articles to load: {df_new_fact.count()}")
            except Exception as e:
                logger.warning(f"Could not read existing urls from fact_articles (table might not exist yet): {str(e)}")
                df_new_fact = df_fact

            df_new_fact.cache()
            self._write_jdbc_table(df_new_fact, "fact_articles", mode="append")
            final_count = df_new_fact.count()
            logger.info(f"Successfully loaded {final_count} NEW articles to fact_articles")
            return final_count

        except Exception as e:
            logger.error(f"Error loading fact_articles: {str(e)}")
            logger.error(traceback.format_exc())
            return 0

    def load_trending_topics(self):
        """Load trending topics from Gold to PostgreSQL"""
        try:
            gold_path = f"s3a://{self.minio_bucket_gold}/trending_topics/"
            logger.info(f"Loading trending topics from {gold_path}")

            df = self.spark.read \
                .option("recursiveFileLookup", "true") \
                .json(gold_path)

            df.cache()
            count_before = df.count()
            logger.info(f"Trending topics read count: {count_before}")
            if count_before == 0:
                return 0

            source_values = [row.source for row in df.select("source").distinct().collect() if row.source]
            self._upsert_dim_values("dim_source", "source_name", source_values)

            source_dim = self._build_source_dim().select("source_id", "source_norm")
            df_norm = df.withColumn("source_norm", lower(trim(col("source")))) \
                .withColumn("date", to_date(coalesce(col("article_date"), col("date"))))

            df_joined = df_norm.join(source_dim, on="source_norm", how="left") \
                .select(
                    col("keyword"),
                    col("frequency").cast("int"),
                    col("date"),
                    col("source_id"),
                    col("trend_score"),
                )

            df_joined.cache()
            df_joined.show(5, truncate=False)
            self._write_jdbc_table(df_joined, "analytics_trending_topics", mode="append")
            final_count = df_joined.count()
            logger.info(f"Loaded {final_count} trending topics to PostgreSQL")
            return final_count

        except Exception as e:
            logger.error(f"Error loading trending topics: {str(e)}")
            return 0

    def load_daily_stats(self):
        """Load daily statistics from Gold to PostgreSQL"""
        try:
            gold_path = f"s3a://{self.minio_bucket_gold}/daily_stats/"
            logger.info(f"Loading daily statistics from {gold_path}")

            df = self.spark.read \
                .option("recursiveFileLookup", "true") \
                .json(gold_path)

            df.cache()
            count_before = df.count()
            logger.info(f"Daily stats read count: {count_before}")
            if count_before == 0:
                return 0

            source_values = [row.source for row in df.select("source").distinct().collect() if row.source]
            category_values = [row.category for row in df.select("category").distinct().collect() if row.category]
            self._upsert_dim_values("dim_source", "source_name", source_values)
            self._upsert_dim_values("dim_category", "category_name", category_values)

            source_dim = self._build_source_dim().select("source_id", "source_norm")
            category_dim = self._build_category_dim().select("category_id", "category_norm")

            df_joined = df.withColumn("source_norm", lower(trim(col("source")))) \
                .withColumn("category_norm", lower(trim(col("category")))) \
                .withColumn("date", to_date(col("article_date"))) \
                .join(source_dim, on="source_norm", how="left") \
                .join(category_dim, on="category_norm", how="left") \
                .select(
                    col("date"),
                    col("source_id"),
                    col("category_id"),
                    col("article_count").cast("int"),
                    col("avg_word_count").cast("decimal(8,2)"),
                    col("quality_avg").cast("decimal(3,2)"),
                    current_timestamp().alias("created_at"),
                )

            df_joined.cache()
            df_joined.show(5, truncate=False)
            self._write_jdbc_table(df_joined, "analytics_daily_stats", mode="append")
            final_count = df_joined.count()
            logger.info(f"Loaded {final_count} daily statistics to PostgreSQL")
            return final_count

        except Exception as e:
            logger.error(f"Error loading daily statistics: {str(e)}")
            return 0

    def load_source_stats(self):
        """Load source statistics from Gold to PostgreSQL"""
        try:
            gold_path = f"s3a://{self.minio_bucket_gold}/source_stats/"
            logger.info(f"Loading source statistics from {gold_path}")

            df = self.spark.read \
                .option("recursiveFileLookup", "true") \
                .json(gold_path)

            df.cache()
            count_before = df.count()
            logger.info(f"Source stats read count: {count_before}")
            if count_before == 0:
                return 0

            source_values = [row.source for row in df.select("source").distinct().collect() if row.source]
            self._upsert_dim_values("dim_source", "source_name", source_values)

            source_dim = self._build_source_dim().select("source_id", "source_norm")

            df_joined = df.withColumn("source_norm", lower(trim(col("source")))) \
                .join(source_dim, on="source_norm", how="inner") \
                .select(
                    col("source_id"),
                    col("total_articles").cast("int"),
                    col("quality_score").cast("decimal(3,2)").alias("avg_quality_score"),
                    to_timestamp(col("last_article_date")).alias("last_article_date"),
                    col("active_status"),
                    current_timestamp().alias("created_at"),
                    current_timestamp().alias("updated_at"),
                )

            df_joined.cache()
            df_joined.show(5, truncate=False)
            self._write_jdbc_table(df_joined, "analytics_source_stats", mode="append")
            final_count = df_joined.count()
            logger.info(f"Loaded {final_count} source statistics to PostgreSQL")
            return final_count

        except Exception as e:
            logger.error(f"Error loading source statistics: {str(e)}")
            return 0

    def load_quality_checks(self):
        """Load quality checks from Gold to PostgreSQL"""
        try:
            gold_path = f"s3a://{self.minio_bucket_gold}/quality_checks/"
            logger.info(f"Loading quality checks from {gold_path}")

            df = self.spark.read \
                .option("recursiveFileLookup", "true") \
                .json(gold_path)

            df.cache()
            count_before = df.count()
            logger.info(f"Quality checks read count: {count_before}")
            if count_before == 0:
                return 0

            df.printSchema()
            df_show = df.limit(5)
            df_show.show(truncate=False)

            # Drop details column to avoid JSON type error with Spark JDBC
            # Drop passed_records as it is not in the Postgres table schema
            columns_to_drop = [c for c in ["details", "passed_records"] if c in df.columns]
            if columns_to_drop:
                df = df.drop(*columns_to_drop)

            df.cache()
            self._write_jdbc_table(df, "quality_checks", mode="append")
            final_count = df.count()
            logger.info(f"Loaded {final_count} quality checks to PostgreSQL")
            return final_count

        except Exception as e:
            logger.error(f"Error loading quality checks: {str(e)}")
            return 0

    def load_bronze_raw_articles(self):
        """Load raw articles from Bronze to PostgreSQL bronze_raw_articles table"""
        try:
            bronze_path = f"s3a://{self.minio_bucket_bronze}/articles/"
            logger.info(f"Loading raw articles from Bronze path: {bronze_path}")

            df = self.spark.read.schema(BRONZE_SCHEMA) \
                .option("recursiveFileLookup", "true") \
                .option("multiLine", "true") \
                .json(bronze_path)

            df.cache()
            initial_count = df.count()
            logger.info(f"Read {initial_count} articles from Bronze layer")
            if initial_count == 0:
                logger.warning("No articles found in Bronze layer")
                return 0

            # Prepare DataFrame for PostgreSQL
            df_bronze = df.select(
                col("title"),
                col("content"),
                col("author"),
                col("url"),
                col("source"),
                col("category"),
                to_timestamp(col("publication_date")).alias("publication_date"),
                to_timestamp(col("collected_at")).alias("collected_at"),
                current_timestamp().alias("created_at")
            ).dropDuplicates(["url"])

            logger.info("Prepared bronze_raw_articles DataFrame for PostgreSQL")
            df_bronze.show(5, truncate=False)

            # Incremental load: Only insert raw articles whose URL is not already in bronze_raw_articles
            try:
                existing_urls_df = self._read_jdbc_table("bronze_raw_articles").select("url")
                df_new_bronze = df_bronze.join(existing_urls_df, on="url", how="left_anti")
                logger.info(f"Filtered out existing raw articles. New articles to load: {df_new_bronze.count()}")
            except Exception as e:
                logger.warning(f"Could not read existing urls from bronze_raw_articles (table might not exist yet): {str(e)}")
                df_new_bronze = df_bronze

            df_new_bronze.cache()
            self._write_jdbc_table(df_new_bronze, "bronze_raw_articles", mode="append")
            final_count = df_new_bronze.count()
            logger.info(f"Successfully loaded {final_count} NEW raw articles to bronze_raw_articles")
            return final_count

        except Exception as e:
            logger.error(f"Error loading bronze_raw_articles: {str(e)}")
            logger.error(traceback.format_exc())
            return 0

    def log_data_lineage(self, source_table, target_table, records_processed, status):
        """Log data lineage to PostgreSQL"""
        try:
            cursor = self.pg_conn.cursor()

            query = """
                INSERT INTO data_lineage 
                (source_table, target_table, transformation_name, execution_date, status, records_processed, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """

            cursor.execute(
                query,
                (
                    source_table,
                    target_table,
                    f"Load {source_table} to {target_table}",
                    datetime.utcnow(),
                    status,
                    records_processed,
                    datetime.utcnow(),
                ),
            )

            self.pg_conn.commit()
            cursor.close()
            logger.info(f"Logged data lineage: {source_table} -> {target_table}")

        except Exception as e:
            logger.error(f"Error logging data lineage: {str(e)}")

    def run_full_load(self):
        """Execute full data warehouse load"""
        logger.info("Starting full Data Warehouse load")

        if not self.connect_postgres():
            return False
        if not self.connect_spark():
            return False
        if not self.connect_minio():
            return False

        total_records = 0

        try:
            logger.info("=" * 80)
            logger.info("STEP 0: Loading Bronze layer to PostgreSQL")
            logger.info("=" * 80)
            bronze_count = self.load_bronze_raw_articles()
            total_records += bronze_count
            self.log_data_lineage(
                "bronze/articles",
                "bronze_raw_articles",
                bronze_count,
                "success" if bronze_count > 0 else "failed",
            )

            logger.info("=" * 80)
            logger.info("STEP 1: Generating Gold layer analytics from Silver data")
            logger.info("=" * 80)
            gold_count = self.generate_gold_layer()
            total_records += gold_count
            self.log_data_lineage(
                "silver/articles",
                "gold/",
                gold_count,
                "success" if gold_count > 0 else "failed",
            )

            logger.info("=" * 80)
            logger.info("STEP 2: Loading fact_articles from Silver layer")
            logger.info("=" * 80)
            fact_count = self.load_fact_articles()
            total_records += fact_count
            self.log_data_lineage(
                "silver/articles",
                "fact_articles",
                fact_count,
                "success" if fact_count > 0 else "failed",
            )

            logger.info("=" * 80)
            logger.info("STEP 3: Loading analytics tables from Gold layer")
            logger.info("=" * 80)

            trending_count = self.load_trending_topics()
            total_records += trending_count
            self.log_data_lineage(
                "gold/trending_topics",
                "analytics_trending_topics",
                trending_count,
                "success" if trending_count > 0 else "failed",
            )

            daily_count = self.load_daily_stats()
            total_records += daily_count
            self.log_data_lineage(
                "gold/daily_stats",
                "analytics_daily_stats",
                daily_count,
                "success" if daily_count > 0 else "failed",
            )

            source_count = self.load_source_stats()
            total_records += source_count
            self.log_data_lineage(
                "gold/source_stats",
                "analytics_source_stats",
                source_count,
                "success" if source_count > 0 else "failed",
            )

            # Load quality_checks
            quality_count = self.load_quality_checks()
            # quality_count = 0
            # logger.info("Skipping quality_checks load (JSON column type issue)")
            self.log_data_lineage(
                "gold/quality_checks",
                "quality_checks",
                quality_count,
                "skipped",
            )

            logger.info("=" * 80)
            logger.info(f"Full Data Warehouse load completed. Total records: {total_records}")
            logger.info(f"  - Bronze layer: {bronze_count}")
            logger.info(f"  - Gold layer generation: {gold_count} articles processed")
            logger.info(f"  - fact_articles: {fact_count}")
            logger.info(f"  - analytics_trending_topics: {trending_count}")
            logger.info(f"  - analytics_daily_stats: {daily_count}")
            logger.info(f"  - analytics_source_stats: {source_count}")
            logger.info(f"  - quality_checks: {quality_count}")
            logger.info("=" * 80)
            return True

        except Exception as e:
            logger.error(f"Error in full load: {str(e)}")
            import traceback
            logger.error(traceback.format_exc())
            return False

        finally:
            if self.pg_conn:
                self.pg_conn.close()
            if self.spark:
                self.spark.stop()


def main():
    loader = DataWarehouseLoader()
    success = loader.run_full_load()

    if success:
        logger.info("Data Warehouse load completed successfully")
        exit(0)
    else:
        logger.error("Data Warehouse load failed")
        exit(1)


if __name__ == "__main__":
    main()
