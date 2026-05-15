"""
Kafka Producer - Sends scraped articles to Kafka
"""
import json
import logging
from confluent_kafka import Producer
from datetime import datetime
import os
from typing import List, Dict

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NewsProducer:
    """Kafka producer for news articles"""
    
    def __init__(self, bootstrap_servers: str = None, topic: str = None):
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            'KAFKA_BOOTSTRAP_SERVERS', 
            'kafka:29092'  # Use Kafka internal port from Docker network
        )
        self.topic = topic or os.getenv('KAFKA_TOPIC_ARTICLES', 'news-articles')
        
        conf = {
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': 'news-producer',
        }
        
        self.producer = Producer(conf)
        logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
    
    def delivery_report(self, err, msg):
        """Delivery report callback"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')
    
    def send_article(self, article: Dict) -> bool:
        """Send single article to Kafka"""
        try:
            # Add metadata
            article['kafka_sent_at'] = datetime.utcnow().isoformat()
            
            # Send message
            self.producer.produce(
                self.topic,
                key=article.get('url', 'unknown').encode('utf-8'),
                value=json.dumps(article).encode('utf-8'),
                callback=self.delivery_report
            )
            
            logger.debug(f"Sent article '{article.get('title', 'Unknown')[:50]}...'")
            return True
            
        except Exception as e:
            logger.error(f"Error sending article to Kafka: {str(e)}")
            return False
    
    def send_batch(self, articles: List[Dict]) -> int:
        """Send batch of articles to Kafka"""
        logger.info("=" * 80)
        logger.info(f"Sending batch of {len(articles)} articles to Kafka")
        logger.info(f"Topic: {self.topic}")
        logger.info(f"Bootstrap servers: {self.bootstrap_servers}")
        logger.info("=" * 80)

        sent_count = 0

        for idx, article in enumerate(articles):
            if self.send_article(article):
                sent_count += 1
                logger.info(f"[{sent_count}/{len(articles)}] Sent article from {article.get('source', 'Unknown')}: '{article.get('title', 'Unknown')[:50]}...'")
            else:
                logger.warning(f"Failed to send article {idx+1}/{len(articles)} from {article.get('source', 'Unknown')}")

        # Wait for all messages to be sent
        self.producer.flush()
        logger.info("=" * 80)
        logger.info(f"Successfully sent {sent_count}/{len(articles)} articles to Kafka")
        logger.info("=" * 80)

        if sent_count == 0:
            logger.error("CRITICAL: No articles were sent to Kafka!")
            logger.error("This indicates:")
            logger.error("  1. Kafka connection issues")
            logger.error("  2. Invalid article data")
            logger.error("  3. Producer configuration issues")

        return sent_count
    
    def close(self):
        """Close producer connection"""
        self.producer.flush()
        logger.info("Kafka producer closed")


def produce_articles(articles: List[Dict], topic: str = None):
    """Helper function to produce articles"""
    producer = NewsProducer(topic=topic)
    try:
        producer.send_batch(articles)
    finally:
        producer.close()


if __name__ == "__main__":
    # Test
    test_articles = [
        {
            'title': 'Breaking News: Tech Company Launches New Product',
            'content': 'Lorem ipsum dolor sit amet...',
            'author': 'John Doe',
            'source': 'test',
            'category': 'Technology',
            'url': 'https://example.com/article1',
            'publication_date': datetime.utcnow().isoformat()
        }
    ]
    
    produce_articles(test_articles)
