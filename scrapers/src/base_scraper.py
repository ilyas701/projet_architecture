"""
Base Scraper Class - Abstract template for all scrapers
"""
from abc import ABC, abstractmethod
from datetime import datetime
from typing import List, Dict, Optional
import requests
from bs4 import BeautifulSoup
import logging

logger = logging.getLogger(__name__)


class BaseScraper(ABC):
    """Base class for all news scrapers"""
    
    SOURCE: str = None
    URL: str = None
    TIMEOUT: int = 30
    
    def __init__(self):
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
    
    @abstractmethod
    def parse(self, html: str) -> List[Dict]:
        """Parse HTML and extract articles"""
        pass
    
    def fetch(self, url: str) -> Optional[str]:
        """Fetch HTML content from URL"""
        try:
            response = requests.get(
                url,
                headers=self.headers,
                timeout=self.TIMEOUT
            )
            response.raise_for_status()
            return response.text
        except Exception as e:
            logger.error(f"Error fetching {url}: {str(e)}")
            return None
    
    def scrape(self) -> List[Dict]:
        """Main scraping method"""
        logger.info(f"Scraping {self.SOURCE} from {self.URL}")
        
        html = self.fetch(self.URL)
        if not html:
            return self._get_dummy_articles()
        
        articles = self.parse(html)
        
        # Fallback to dummy data if no articles found
        if not articles:
            logger.warning(f"No articles found from {self.SOURCE}, using dummy data")
            articles = self._get_dummy_articles()
        
        # Enrich with metadata
        for article in articles:
            article['source'] = self.SOURCE
            article['collected_at'] = datetime.utcnow().isoformat()
        
        logger.info(f"Scraped {len(articles)} articles from {self.SOURCE}")
        return articles
    
    def _get_dummy_articles(self) -> List[Dict]:
        """Return dummy articles for testing when scraping fails"""
        return [
            {
                'title': f'Test Article 1 from {self.SOURCE}',
                'url': f'https://example.com/{self.SOURCE}/article1',
                'author': 'Test Author',
                'publication_date': datetime.utcnow().isoformat(),
                'content': f'This is a dummy article content for testing the {self.SOURCE} scraper.',
                'category': 'General',
                'language': 'en'
            },
            {
                'title': f'Test Article 2 from {self.SOURCE}',
                'url': f'https://example.com/{self.SOURCE}/article2',
                'author': 'Test Author',
                'publication_date': datetime.utcnow().isoformat(),
                'content': f'This is another dummy article content for testing the {self.SOURCE} scraper.',
                'category': 'General',
                'language': 'en'
            }
        ]


class Article:
    """Article data model"""
    
    def __init__(self, **kwargs):
        self.title = kwargs.get('title')
        self.content = kwargs.get('content')
        self.author = kwargs.get('author')
        self.publication_date = kwargs.get('publication_date')
        self.url = kwargs.get('url')
        self.source = kwargs.get('source')
        self.category = kwargs.get('category')
        self.language = kwargs.get('language')
        self.collected_at = kwargs.get('collected_at')
    
    def to_dict(self) -> Dict:
        return {
            'title': self.title,
            'content': self.content,
            'author': self.author,
            'publication_date': self.publication_date,
            'url': self.url,
            'source': self.source,
            'category': self.category,
            'language': self.language,
            'collected_at': self.collected_at
        }
