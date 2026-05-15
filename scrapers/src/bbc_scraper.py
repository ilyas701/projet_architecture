"""
BBC Scraper - International news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class BBCScraper(BaseScraper):
    """Scraper for BBC.com (UK)"""
    
    SOURCE = "bbc"
    URL = "https://www.bbc.com/news"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse BBC articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # BBC uses various selectors
        article_elements = soup.select('[data-component="card"]') or soup.select('article') or soup.select('.gs-c-promo')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                link_elem = element.select_one('a[href]')
                title_elem = element.select_one('h3, h2, .gs-c-promo-heading__title')
                date_elem = element.select_one('time, .gs-c-promo-meta, .timestamp')
                
                if not title_elem or not link_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True),
                    'url': link_elem.get('href') if link_elem else None,
                    'author': 'BBC',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': '',
                    'source': self.SOURCE,
                    'category': 'News'
                }
                
                # Make sure URL is absolute
                if article['url'] and not article['url'].startswith('http'):
                    article['url'] = 'https://www.bbc.com' + article['url']
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing BBC article: {str(e)}")
                continue
        
        return articles
