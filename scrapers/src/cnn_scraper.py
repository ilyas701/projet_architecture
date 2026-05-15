"""
CNN Scraper - International news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class CNNScraper(BaseScraper):
    """Scraper for CNN.com (USA)"""
    
    SOURCE = "cnn"
    URL = "https://www.cnn.com/"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse CNN articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # CNN uses various selectors
        article_elements = soup.select('span[data-article-id]') or soup.select('article') or soup.select('[data-analytics-module="article"]')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                link_elem = element.select_one('a[href]')
                title_elem = element.select_one('h3, .container__headline, span.container__headline-text')
                date_elem = element.select_one('span[data-source="publish-date"], time, .container__publish-date')
                
                if not title_elem or not link_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True),
                    'url': link_elem.get('href') if link_elem else None,
                    'author': 'CNN',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': '',
                    'source': self.SOURCE,
                    'category': 'News'
                }
                
                # Make sure URL is absolute
                if article['url'] and not article['url'].startswith('http'):
                    article['url'] = 'https://www.cnn.com' + article['url']
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing CNN article: {str(e)}")
                continue
        
        return articles
