"""
Reuters Scraper - International news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class ReutersScraper(BaseScraper):
    """Scraper for Reuters.com (USA)"""
    
    SOURCE = "reuters"
    URL = "https://www.reuters.com/"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse Reuters articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # Reuters uses various selectors
        article_elements = soup.select('[data-testid="MediaStoryCard"]') or soup.select('article') or soup.select('.story-content')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                link_elem = element.select_one('a[href]')
                title_elem = element.select_one('h3, h2, .text__text__3F6XX')
                date_elem = element.select_one('time, .timestamp, .date-line')
                
                if not title_elem or not link_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True),
                    'url': link_elem.get('href') if link_elem else None,
                    'author': 'Reuters',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': '',
                    'source': self.SOURCE,
                    'category': 'Business'
                }
                
                # Make sure URL is absolute
                if article['url'] and not article['url'].startswith('http'):
                    article['url'] = 'https://www.reuters.com' + article['url']
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing Reuters article: {str(e)}")
                continue
        
        return articles
