"""
Akhbarona Scraper - Morocco news source
"""
from bs4 import BeautifulSoup
from typing import List, Dict
from .base_scraper import BaseScraper
import logging

logger = logging.getLogger(__name__)


class AkhbaronaScraper(BaseScraper):
    """Scraper for Akhbarona.com (Morocco)"""
    
    SOURCE = "akhbarona"
    URL = "https://akhbarona.com/"
    
    def parse(self, html: str) -> List[Dict]:
        """Parse Akhbarona articles"""
        soup = BeautifulSoup(html, 'html.parser')
        articles = []
        
        # Try multiple selectors for robustness
        article_elements = soup.select('article') or soup.select('.news-item') or soup.select('.post')
        
        for element in article_elements[:20]:  # Limit to 20 articles
            try:
                # Extract article data
                title_elem = element.select_one('h2, h3, .title, a[title]')
                link_elem = element.select_one('a[href]')
                author_elem = element.select_one('.author, .writer, [data-author]')
                date_elem = element.select_one('.date, time, .published, [data-date]')
                content_elem = element.select_one('p, .excerpt, .summary, .content-preview')
                
                if not title_elem:
                    continue
                
                article = {
                    'title': title_elem.get_text(strip=True) if title_elem else '',
                    'url': link_elem.get('href') if link_elem else None,
                    'author': author_elem.get_text(strip=True) if author_elem else 'Unknown',
                    'publication_date': date_elem.get_text(strip=True) if date_elem else None,
                    'content': content_elem.get_text(strip=True) if content_elem else '',
                    'source': self.SOURCE,
                    'category': 'General'
                }
                
                # Make sure URL is absolute
                if article['url'] and not article['url'].startswith('http'):
                    article['url'] = 'https://akhbarona.com' + article['url']
                
                if article['title'] and article['url']:
                    articles.append(article)
                    
            except Exception as e:
                logger.error(f"Error parsing Akhbarona article: {str(e)}")
                continue
        
        return articles
