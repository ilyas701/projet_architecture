"""
Categories Page - News Categories Analysis
"""
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine, text
import os

@st.cache_data
def get_db_connection():
    """Create database connection"""
    db_url = f"postgresql://{os.getenv('POSTGRES_USER', 'admin')}:{os.getenv('POSTGRES_PASSWORD', 'admin')}@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', 5432)}/{os.getenv('POSTGRES_DB', 'news_dw')}"
    return create_engine(db_url)

def show_categories():
    """Categories page"""
    st.title("📂 Categories Analysis")
    st.markdown("Analyze article distribution across news categories")
    
    conn = get_db_connection()
    
    try:
        # Overall category statistics
        st.subheader("📊 Category Overview")
        
        df = pd.read_sql("""
            SELECT 
                c.category_name,
                COUNT(fa.article_id) as article_count,
                AVG(fa.word_count) as avg_word_count,
                COUNT(DISTINCT fa.source_id) as source_count,
                ROUND(100.0 * COUNT(fa.article_id) / SUM(COUNT(fa.article_id)) OVER (), 2) as percentage
            FROM fact_articles fa
            JOIN dim_category c ON fa.category_id = c.category_id
            GROUP BY c.category_name
            ORDER BY article_count DESC
        """, conn)
        
        if not df.empty:
            col1, col2 = st.columns(2)
            
            with col1:
                fig1 = px.pie(
                    df,
                    values="article_count",
                    names="category_name",
                    title="Articles Distribution by Category",
                    hole=0.3
                )
                st.plotly_chart(fig1, use_container_width=True)
            
            with col2:
                fig2 = px.bar(
                    df,
                    x="category_name",
                    y="avg_word_count",
                    title="Average Word Count by Category",
                    color="article_count"
                )
                st.plotly_chart(fig2, use_container_width=True)
            
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No category data available yet")
        
        # Category trends over time
        st.subheader("📈 Category Trends Over Time")
        
        df_time = pd.read_sql("""
            SELECT 
                date,
                c.category_name,
                SUM(article_count) as daily_articles
            FROM analytics_daily_stats ds
            JOIN dim_category c ON ds.category_id = c.category_id
            WHERE date >= NOW() - INTERVAL '30 days'
            GROUP BY date, c.category_name
            ORDER BY date
        """, conn)
        
        if not df_time.empty:
            fig = px.line(
                df_time,
                x="date",
                y="daily_articles",
                color="category_name",
                title="Daily Article Count by Category (Last 30 Days)",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Language distribution by category
        st.subheader("🌐 Language Distribution by Category")
        
        df_lang = pd.read_sql("""
            SELECT 
                c.category_name,
                l.language_name,
                COUNT(fa.article_id) as article_count
            FROM fact_articles fa
            JOIN dim_category c ON fa.category_id = c.category_id
            JOIN dim_language l ON fa.language_id = l.language_id
            GROUP BY c.category_name, l.language_name
            ORDER BY c.category_name, article_count DESC
        """, conn)
        
        if not df_lang.empty:
            fig = px.bar(
                df_lang,
                x="category_name",
                y="article_count",
                color="language_name",
                title="Article Count by Category and Language",
                barmode="stack"
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Category quality analysis
        st.subheader("✅ Category Quality Analysis")
        
        df_quality = pd.read_sql("""
            SELECT 
                c.category_name,
                COUNT(fa.article_id) as total_articles,
                AVG(fa.quality_score) as avg_quality_score,
                COUNT(CASE WHEN fa.quality_score >= 0.8 THEN 1 END) as high_quality_count,
                ROUND(100.0 * COUNT(CASE WHEN fa.quality_score >= 0.8 THEN 1 END) / COUNT(fa.article_id), 2) as high_quality_percentage
            FROM fact_articles fa
            JOIN dim_category c ON fa.category_id = c.category_id
            GROUP BY c.category_name
            ORDER BY avg_quality_score DESC
        """, conn)
        
        if not df_quality.empty:
            fig = px.scatter(
                df_quality,
                x="total_articles",
                y="avg_quality_score",
                size="high_quality_count",
                color="category_name",
                title="Category Quality vs Volume",
                hover_data=["high_quality_percentage"]
            )
            st.plotly_chart(fig, use_container_width=True)
            
            st.dataframe(df_quality, use_container_width=True)
        
    except Exception as e:
        st.error(f"Error loading categories: {str(e)}")

if __name__ == "__main__":
    show_categories()
