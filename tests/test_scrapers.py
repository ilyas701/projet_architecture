"""
Unit tests for web scrapers
"""
import pytest
from unittest.mock import Mock, patch
from scrapers.src.hespress_scraper import HespressScraper
from scrapers.src.cnn_scraper import CNNScraper
from scrapers.src.bbc_scraper import BBCScraper
from scrapers.src.base_scraper import BaseScraper, Article


class TestBaseScraper:
    """Test base scraper functionality"""
    
    def test_article_to_dict(self):
        """Test Article to_dict conversion"""
        article = Article(
            title="Test Title",
            content="Test Content",
            author="Test Author",
            publication_date="2024-01-01",
            url="https://example.com/test",
            source="test",
            category="News",
            language="en",
            collected_at="2024-01-01T12:00:00Z"
        )
        
        article_dict = article.to_dict()
        
        assert article_dict['title'] == "Test Title"
        assert article_dict['content'] == "Test Content"
        assert article_dict['author'] == "Test Author"
        assert article_dict['url'] == "https://example.com/test"
    
    def test_base_scraper_initialization(self):
        """Test BaseScraper initialization"""
        scraper = BaseScraper()
        
        assert scraper.SOURCE is None
        assert scraper.URL is None
        assert scraper.TIMEOUT == 30
        assert 'User-Agent' in scraper.headers


class TestHespressScraper:
    """Test Hespress scraper"""
    
    def test_scraper_initialization(self):
        """Test HespressScraper initialization"""
        scraper = HespressScraper()
        
        assert scraper.SOURCE == "hespress"
        assert scraper.URL == "https://www.hespress.com/"
    
    @patch('scrapers.src.hespress_scraper.HespressScraper.fetch')
    def test_parse_empty_html(self, mock_fetch):
        """Test parsing empty HTML"""
        scraper = HespressScraper()
        mock_fetch.return_value = ""
        
        articles = scraper.parse("")
        
        assert articles == []
    
    @patch('scrapers.src.hespress_scraper.HespressScraper.fetch')
    def test_parse_with_articles(self, mock_fetch):
        """Test parsing HTML with articles"""
        scraper = HespressScraper()
        html = """
        <article>
            <h2>Test Title</h2>
            <a href="/article1">Link</a>
            <p>Test content</p>
        </article>
        """
        mock_fetch.return_value = html
        
        articles = scraper.parse(html)
        
        assert len(articles) > 0


class TestCNNScraper:
    """Test CNN scraper"""
    
    def test_scraper_initialization(self):
        """Test CNNScraper initialization"""
        scraper = CNNScraper()
        
        assert scraper.SOURCE == "cnn"
        assert scraper.URL == "https://www.cnn.com/"
    
    @patch('scrapers.src.cnn_scraper.CNNScraper.fetch')
    def test_parse_empty_html(self, mock_fetch):
        """Test parsing empty HTML"""
        scraper = CNNScraper()
        mock_fetch.return_value = ""
        
        articles = scraper.parse("")
        
        assert articles == []


class TestBBCScraper:
    """Test BBC scraper"""
    
    def test_scraper_initialization(self):
        """Test BBCScraper initialization"""
        scraper = BBCScraper()
        
        assert scraper.SOURCE == "bbc"
        assert scraper.URL == "https://www.bbc.com/news"


class TestArticleModel:
    """Test Article data model"""
    
    def test_article_creation(self):
        """Test Article creation with all fields"""
        article = Article(
            title="Test",
            content="Content",
            author="Author",
            publication_date="2024-01-01",
            url="https://example.com",
            source="test",
            category="News",
            language="en",
            collected_at="2024-01-01T12:00:00Z"
        )
        
        assert article.title == "Test"
        assert article.content == "Content"
        assert article.author == "Author"
    
    def test_article_with_missing_fields(self):
        """Test Article creation with missing fields"""
        article = Article(title="Test")
        
        assert article.title == "Test"
        assert article.content is None
        assert article.author is None
    
    def test_article_to_dict_completeness(self):
        """Test Article to_dict returns all fields"""
        article = Article(
            title="Test",
            content="Content",
            author="Author",
            publication_date="2024-01-01",
            url="https://example.com",
            source="test",
            category="News",
            language="en",
            collected_at="2024-01-01T12:00:00Z"
        )
        
        article_dict = article.to_dict()
        
        expected_keys = ['title', 'content', 'author', 'publication_date', 
                        'url', 'source', 'category', 'language', 'collected_at']
        
        for key in expected_keys:
            assert key in article_dict


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
