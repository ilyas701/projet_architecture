-- ==========================================
-- Generate analytics_daily_stats from fact_articles
-- ==========================================
-- This SQL generates daily statistics from the fact_articles table
-- It aggregates data by date, source, and category

INSERT INTO analytics_daily_stats (
    date,
    source_id,
    category_id,
    article_count,
    avg_word_count,
    quality_avg,
    created_at,
    updated_at
)
SELECT
    DATE(publication_date) as date,
    COALESCE(ds.source_id, 1) as source_id,
    COALESCE(dc.category_id, 1) as category_id,
    COUNT(*) as article_count,
    CAST(AVG(word_count) AS DECIMAL(8,2)) as avg_word_count,
    CAST(AVG(quality_score) AS DECIMAL(3,2)) as quality_avg,
    NOW() as created_at,
    NOW() as updated_at
FROM fact_articles fa
LEFT JOIN dim_source ds ON fa.source_id = ds.source_id
LEFT JOIN dim_category dc ON fa.category_id = dc.category_id
WHERE publication_date IS NOT NULL
GROUP BY DATE(publication_date), COALESCE(ds.source_id, 1), COALESCE(dc.category_id, 1)
ON CONFLICT (date, source_id, category_id) 
DO UPDATE SET
    article_count = EXCLUDED.article_count,
    avg_word_count = EXCLUDED.avg_word_count,
    quality_avg = EXCLUDED.quality_avg,
    updated_at = NOW();

-- Verify the results
SELECT 
    date,
    source_id,
    category_id,
    article_count,
    avg_word_count,
    quality_avg,
    created_at
FROM analytics_daily_stats
ORDER BY date DESC
LIMIT 10;
