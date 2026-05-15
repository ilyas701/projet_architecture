"""
Hespress Scraper - Morocco news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class HespressScraper(BaseScraper):
    """Scraper for Hespress.com (Morocco)"""
    
    SOURCE = "hespress"
    URL = "https://www.hespress.com/"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse Hespress articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # Try multiple selectors for robustness
        article_elements = soup.select('article') or soup.select('.article') or soup.select('[data-article]')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                title_elem = element.select_one('h2, h3, .title, [data-title]')
                link_elem = element.select_one('a[href]')
                author_elem = element.select_one('.author, [data-author]')
                date_elem = element.select_one('.date, time, [data-date]')
                content_elem = element.select_one('p, .excerpt, [data-excerpt]')
                
                if not title_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True),
                    'url': link_elem.get('href') if link_elem else None,
                    'author': author_elem.get_text(strip=True) if author_elem else 'Unknown',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': content_elem.get_text(strip=True) if content_elem else '',
                    'source': self.SOURCE,
                    'category': 'General'
                }
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing article: {str(e)}")
                continue
        
        return articles
