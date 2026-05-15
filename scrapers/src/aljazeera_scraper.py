"""
Al Jazeera Scraper - International news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class AlJazeeraScraper(BaseScraper):
    """Scraper for AlJazeera.com (Qatar)"""
    
    SOURCE = "aljazeera"
    URL = "https://www.aljazeera.com/"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse Al Jazeera articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # Al Jazeera uses various selectors
        article_elements = soup.select('article') or soup.select('.gc__card') or soup.select('[data-component="ArticleCard"]')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                link_elem = element.select_one('a[href]')
                title_elem = element.select_one('h3, h2, .gc__headline')
                date_elem = element.select_one('time, .date, .timestamp')
                
                if not title_elem or not link_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True),
                    'url': link_elem.get('href') if link_elem else None,
                    'author': 'Al Jazeera',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': '',
                    'source': self.SOURCE,
                    'category': 'World'
                }
                
                # Make sure URL is absolute
                if article['url'] and not article['url'].startswith('http'):
                    article['url'] = 'https://www.aljazeera.com' + article['url']
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing Al Jazeera article: {str(e)}")
                continue
        
        return articles
