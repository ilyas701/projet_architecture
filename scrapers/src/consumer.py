"""
Kafka Consumer - Receives articles from Kafka and stores to MinIO (Bronze layer)
"""
import json
import logging
import os
import time
from io import BytesIO
from confluent_kafka import Consumer, KafkaException
from datetime import datetime
from minio import Minio
from minio.error import S3Error
import uuid
from typing import Dict

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NewsConsumer:
    """Kafka consumer for news articles - stores to MinIO"""
    
    def __init__(
        self,
        bootstrap_servers: str = None,
        group_id: str = None,
        topic: str = None,
        consumer_timeout_ms: int = 10000,
    ):
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            'KAFKA_BOOTSTRAP_SERVERS',
            'kafka:29092'  # Use Kafka internal port from Docker network
        )
        self.topic = topic or os.getenv('KAFKA_TOPIC_ARTICLES', 'news-articles')
        self.group_id = group_id or 'bronze-layer'
        
        self.consumer_timeout_ms = consumer_timeout_ms

        # Initialize Kafka consumer
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
        })
        self.consumer.subscribe([self.topic])
        
        # Initialize MinIO client
        self.minio_host = os.getenv('MINIO_HOST', 'localhost')
        self.minio_port = int(os.getenv('MINIO_PORT', 9000))
        self.minio_access_key = os.getenv('MINIO_ROOT_USER', 'minioadmin')
        self.minio_secret_key = os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin')
        self.minio_bucket = os.getenv('MINIO_BUCKET_BRONZE', 'bronze')
        
        self.minio_client = Minio(
            f"{self.minio_host}:{self.minio_port}",
            access_key=self.minio_access_key,
            secret_key=self.minio_secret_key,
            secure=False
        )
        
        # Ensure bucket exists
        self._ensure_bucket()
        
        logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
        logger.info(f"Connected to MinIO at {self.minio_host}:{self.minio_port}")
    
    def _ensure_bucket(self):
        """Create MinIO bucket if it doesn't exist"""
        try:
            if not self.minio_client.bucket_exists(self.minio_bucket):
                self.minio_client.make_bucket(self.minio_bucket)
                logger.info(f"Created MinIO bucket: {self.minio_bucket}")
            else:
                logger.debug(f"Bucket {self.minio_bucket} already exists")
        except S3Error as e:
            logger.error(f"Error checking/creating bucket: {str(e)}")
    
    def store_to_minio(self, article: Dict) -> bool:
        """Store article to MinIO Bronze layer"""
        try:
            # Generate unique filename
            timestamp = datetime.utcnow().strftime('%Y/%m/%d/%H/%M')
            article_id = str(uuid.uuid4())
            object_name = f"articles/{timestamp}/{article_id}.json"
            
            # Convert article to JSON
            article_json = json.dumps(article, ensure_ascii=False, default=str)
            article_bytes = article_json.encode('utf-8')
            
            # Upload to MinIO
            self.minio_client.put_object(
                self.minio_bucket,
                object_name,
                BytesIO(article_bytes),
                len(article_bytes),
                content_type="application/json"
            )
            
            logger.debug(f"Stored article to MinIO: {object_name}")
            return True
            
        except S3Error as e:
            logger.error(f"Error storing article to MinIO: {str(e)}")
            return False
    
    def consume_and_store(self, max_messages: int = None):
        """Consume messages from Kafka and store to MinIO"""
        logger.info("=" * 80)
        logger.info(f"Starting consumption from topic: {self.topic}")
        logger.info(f"Max messages: {max_messages if max_messages else 'unlimited'}")
        logger.info(f"Timeout: {self.consumer_timeout_ms}ms")
        logger.info("=" * 80)

        message_count = 0
        stored_count = 0
        error_count = 0
        
        try:
            idle_deadline = time.monotonic() + (self.consumer_timeout_ms / 1000)

            while True:
                message = self.consumer.poll(1.0)

                if message is None:
                    if time.monotonic() >= idle_deadline:
                        logger.info("No more Kafka messages before timeout")
                        break
                    continue

                if message.error():
                    raise KafkaException(message.error())

                idle_deadline = time.monotonic() + (self.consumer_timeout_ms / 1000)

                try:
                    message_count += 1
                    article = json.loads(message.value().decode('utf-8'))

                    logger.debug(f"Message {message_count}: Article from {article.get('source', 'Unknown')}")

                    # Add consumption metadata
                    article['consumed_at'] = datetime.utcnow().isoformat()
                    article['kafka_partition'] = message.partition()
                    article['kafka_offset'] = message.offset()

                    # Store to MinIO
                    if self.store_to_minio(article):
                        stored_count += 1
                        logger.info(
                            f"[{stored_count}/{message_count}] Stored article: '{article.get('title', 'Unknown')[:50]}...' "
                            f"from {article.get('source', 'Unknown')}"
                        )
                    else:
                        logger.warning(f"Failed to store article from {article.get('source', 'Unknown')}")

                    if max_messages and message_count >= max_messages:
                        logger.info(f"Reached max messages limit: {max_messages}")
                        break

                except Exception as e:
                    error_count += 1
                    logger.error(f"Error processing message: {str(e)}")
                    continue
        
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")

        finally:
            self.consumer.close()
            logger.info("=" * 80)
            logger.info(
                f"Consumer stopped. Processed: {message_count}, Stored: {stored_count}, Errors: {error_count}"
            )
            logger.info("=" * 80)

        if stored_count == 0:
            logger.error("=" * 80)
            logger.error(
                f"CRITICAL: No articles were stored to MinIO Bronze. Processed: {message_count}, Errors: {error_count}"
            )
            logger.error("This indicates either:")
            logger.error("  1. No messages in Kafka topic (scrapers may have failed)")
            logger.error("  2. MinIO connection issues")
            logger.error("  3. Consumer configuration issues")
            logger.error("=" * 80)
            raise RuntimeError(
                f"No articles were stored to MinIO Bronze. Processed: {message_count}, Errors: {error_count}"
            )


if __name__ == "__main__":
    consumer = NewsConsumer()
    # Consume indefinitely
    consumer.consume_and_store()
