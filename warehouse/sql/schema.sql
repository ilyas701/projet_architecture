-- ============================================
-- NEWS ANALYTICS DATA WAREHOUSE - SCHEMA
-- PostgreSQL Version
-- ============================================

-- ============================================
-- DIMENSION TABLES
-- ============================================

-- Dimension: Sources
CREATE TABLE IF NOT EXISTS dim_source (
    source_id SERIAL PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL UNIQUE,
    source_url VARCHAR(500),
    country_code VARCHAR(2),
    language VARCHAR(10),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension: Categories
CREATE TABLE IF NOT EXISTS dim_category (
    category_id SERIAL PRIMARY KEY,
    category_name VARCHAR(100) NOT NULL UNIQUE,
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension: Languages
CREATE TABLE IF NOT EXISTS dim_language (
    language_id SERIAL PRIMARY KEY,
    language_code VARCHAR(10) NOT NULL UNIQUE,
    language_name VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension: Time
CREATE TABLE IF NOT EXISTS dim_time (
    time_id SERIAL PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    year INT,
    month INT,
    day INT,
    week INT,
    day_of_week VARCHAR(10),
    is_weekend BOOLEAN,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- BRONZE LAYER TABLE
-- ============================================

-- Bronze: Raw Articles (staging layer)
CREATE TABLE IF NOT EXISTS bronze_raw_articles (
    bronze_id SERIAL PRIMARY KEY,
    title VARCHAR(500),
    content TEXT,
    author VARCHAR(200),
    url VARCHAR(1000),
    source VARCHAR(100),
    category VARCHAR(100),
    publication_date TIMESTAMP,
    collected_at TIMESTAMP,
    raw_data JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(url)
);

-- ============================================
-- FACT TABLES
-- ============================================

-- Fact: Articles
CREATE TABLE IF NOT EXISTS fact_articles (
    article_id SERIAL PRIMARY KEY,
    title VARCHAR(500) NOT NULL,
    content TEXT,
    author VARCHAR(200),
    source_id INT REFERENCES dim_source(source_id),
    category_id INT REFERENCES dim_category(category_id),
    language_id INT REFERENCES dim_language(language_id),
    publication_date TIMESTAMP,
    collection_date TIMESTAMP,
    url VARCHAR(1000) UNIQUE,
    
    -- Quality metrics
    word_count INT,
    is_duplicate BOOLEAN DEFAULT FALSE,
    quality_score DECIMAL(3,2),
    
    -- Audit fields
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    data_source VARCHAR(50)
);

-- ============================================
-- ANALYTICS TABLES
-- ============================================

-- Analytics: Trending Topics
CREATE TABLE IF NOT EXISTS analytics_trending_topics (
    trend_id SERIAL PRIMARY KEY,
    keyword VARCHAR(200) NOT NULL,
    frequency INT,
    date DATE,
    source_id INT REFERENCES dim_source(source_id),
    trend_score DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(keyword, date, source_id)
);

-- Analytics: Daily Statistics
CREATE TABLE IF NOT EXISTS analytics_daily_stats (
    stat_id SERIAL PRIMARY KEY,
    date DATE NOT NULL,
    source_id INT REFERENCES dim_source(source_id),
    category_id INT REFERENCES dim_category(category_id),
    article_count INT,
    avg_word_count DECIMAL(8,2),
    quality_avg DECIMAL(3,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(date, source_id, category_id)
);

-- Analytics: Source Statistics
CREATE TABLE IF NOT EXISTS analytics_source_stats (
    source_stat_id SERIAL PRIMARY KEY,
    source_id INT NOT NULL REFERENCES dim_source(source_id),
    total_articles INT,
    avg_quality_score DECIMAL(3,2),
    last_article_date TIMESTAMP,
    active_status VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    UNIQUE(source_id)
);

-- ============================================
-- QUALITY & MONITORING TABLES
-- ============================================

-- Data Quality Logs
CREATE TABLE IF NOT EXISTS quality_checks (
    check_id SERIAL PRIMARY KEY,
    table_name VARCHAR(100),
    check_type VARCHAR(50),
    check_name VARCHAR(200),
    total_records INT,
    failed_records INT,
    pass_rate DECIMAL(5,2),
    check_timestamp TIMESTAMP,
    details JSON,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Data Lineage
CREATE TABLE IF NOT EXISTS data_lineage (
    lineage_id SERIAL PRIMARY KEY,
    source_table VARCHAR(100),
    target_table VARCHAR(100),
    transformation_name VARCHAR(200),
    execution_date TIMESTAMP,
    status VARCHAR(20),
    records_processed INT,
    processing_time_seconds DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- INDEXES
-- ============================================

CREATE INDEX IF NOT EXISTS idx_dim_source_country ON dim_source(country_code);
CREATE INDEX IF NOT EXISTS idx_dim_category_name ON dim_category(category_name);
CREATE INDEX IF NOT EXISTS idx_fact_articles_url ON fact_articles(url);
CREATE INDEX IF NOT EXISTS idx_fact_articles_date ON fact_articles(publication_date);
CREATE INDEX IF NOT EXISTS idx_analytics_trends_date ON analytics_trending_topics(date);
CREATE INDEX IF NOT EXISTS idx_quality_table_type ON quality_checks(table_name, check_type);

-- ============================================
-- INITIAL DATA
-- ============================================

-- Insert default languages
INSERT INTO dim_language (language_code, language_name) VALUES
('en', 'English'),
('fr', 'French'),
('ar', 'Arabic'),
('es', 'Spanish'),
('de', 'German')
ON CONFLICT (language_code) DO NOTHING;

-- Insert default categories
INSERT INTO dim_category (category_name) VALUES
('Politics'),
('Technology'),
('Business'),
('Sports'),
('Entertainment'),
('Health'),
('Science'),
('World'),
('Opinion'),
('Local')
ON CONFLICT (category_name) DO NOTHING;

-- Insert default sources
INSERT INTO dim_source (source_name, country_code, language) VALUES
('Hespress', 'MA', 'ar'),
('CNN', 'US', 'en'),
('BBC', 'UK', 'en'),
('Reuters', 'US', 'en'),
('Al Jazeera', 'QA', 'en')
ON CONFLICT (source_name) DO NOTHING;
