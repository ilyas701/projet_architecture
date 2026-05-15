"""
Streamlit Main App - News Analytics Platform
"""
import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine, text
import os

# Configuration Streamlit
st.set_page_config(
    page_title="📰 News Analytics Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Styling
st.markdown("""
<style>
    .main { padding: 0rem 0rem; }
    .metric-card { background-color: #f0f2f6; padding: 20px; border-radius: 10px; }
    .header { font-size: 2rem; font-weight: bold; color: #1f77b4; margin-bottom: 20px; }
</style>
""", unsafe_allow_html=True)

# ============================================
# DATABASE CONNECTION
# ============================================

@st.cache_resource
def get_db_connection():
    """Create database connection"""
    db_url = f"postgresql://{os.getenv('POSTGRES_USER', 'admin')}:{os.getenv('POSTGRES_PASSWORD', 'admin')}@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', 5432)}/{os.getenv('POSTGRES_DB', 'news_dw')}"
    return create_engine(db_url)

# ============================================
# MAIN APP
# ============================================

def main():
    # Header
    st.markdown('<p class="header">📰 News Analytics Dashboard</p>', unsafe_allow_html=True)
    st.markdown("Real-time news collection, processing and analytics platform")
    
    # Sidebar Navigation
    st.sidebar.title("🗂️ Navigation")
    page = st.sidebar.radio(
        "Select Page:",
        ["🏠 Overview", "📊 Trends", "🌍 Sources", "📂 Categories", "✅ Quality"]
    )
    
    # Sidebar Stats
    st.sidebar.markdown("---")
    st.sidebar.subheader("📈 System Stats")
    
    try:
        conn = get_db_connection()
        
        # Total Articles
        total_articles = pd.read_sql(
            "SELECT COUNT(*) as count FROM fact_articles",
            conn
        )['count'].iloc[0]
        st.sidebar.metric("📄 Total Articles", f"{total_articles:,}")
        
        # Sources Count
        sources_count = pd.read_sql(
            "SELECT COUNT(DISTINCT source_id) as count FROM fact_articles",
            conn
        )['count'].iloc[0]
        st.sidebar.metric("🌐 Active Sources", sources_count)
        
        # Last 24h
        articles_24h = pd.read_sql(
            "SELECT COUNT(*) as count FROM fact_articles WHERE collection_date > NOW() - INTERVAL '24 hours'",
            conn
        )['count'].iloc[0]
        st.sidebar.metric("🕐 Last 24h", articles_24h)
        
    except Exception as e:
        st.sidebar.error(f"❌ Connection Error: {str(e)}")
    
    # ============================================
    # PAGE ROUTING
    # ============================================
    
    if page == "🏠 Overview":
        show_overview()
    elif page == "📊 Trends":
        show_trends()
    elif page == "🌍 Sources":
        show_sources()
    elif page == "📂 Categories":
        show_categories()
    elif page == "✅ Quality":
        show_quality()

# ============================================
# PAGE FUNCTIONS
# ============================================

def show_overview():
    """Overview page"""
    st.subheader("📊 System Overview")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Articles Collected", "12,450", "+450 today")
    
    with col2:
        st.metric("Data Sources", "8", "Active")
    
    with col3:
        st.metric("Processing Lag", "2 min", "-0.5 min")
    
    with col4:
        st.metric("Data Quality", "96.5%", "+0.5%")
    
    # Recent Articles
    st.markdown("---")
    st.subheader("📰 Recent Articles")
    
    try:
        conn = get_db_connection()
        df = pd.read_sql("""
            SELECT 
                title,
                author,
                publication_date,
                source_id,
                word_count,
                quality_score
            FROM fact_articles
            ORDER BY publication_date DESC
            LIMIT 10
        """, conn)
        
        st.dataframe(df, use_container_width=True)
    except Exception as e:
        st.error(f"Error loading articles: {str(e)}")

def show_trends():
    """Trends page"""
    st.subheader("🔥 Trending Topics")
    
    try:
        conn = get_db_connection()
        
        # Top Keywords
        df = pd.read_sql("""
            SELECT keyword, frequency, trend_score
            FROM analytics_trending_topics
            WHERE date >= NOW() - INTERVAL '7 days'
            ORDER BY trend_score DESC
            LIMIT 20
        """, conn)
        
        if not df.empty:
            fig = px.bar(
                df.head(10),
                x="frequency",
                y="keyword",
                orientation="h",
                title="Top 10 Trending Topics",
                color="trend_score"
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No trends data available yet")
            
    except Exception as e:
        st.error(f"Error loading trends: {str(e)}")

def show_sources():
    """Sources page"""
    st.subheader("🌍 News Sources Analysis")
    
    try:
        conn = get_db_connection()
        
        # Articles by source
        df = pd.read_sql("""
            SELECT 
                s.source_name,
                COUNT(fa.article_id) as article_count,
                AVG(fa.quality_score) as avg_quality,
                MAX(fa.publication_date) as last_article
            FROM fact_articles fa
            JOIN dim_source s ON fa.source_id = s.source_id
            GROUP BY s.source_name
            ORDER BY article_count DESC
        """, conn)
        
        if not df.empty:
            col1, col2 = st.columns(2)
            
            with col1:
                fig1 = px.pie(
                    df,
                    values="article_count",
                    names="source_name",
                    title="Articles Distribution by Source"
                )
                st.plotly_chart(fig1, use_container_width=True)
            
            with col2:
                fig2 = px.bar(
                    df,
                    x="source_name",
                    y="avg_quality",
                    title="Average Quality Score by Source",
                    color="avg_quality"
                )
                st.plotly_chart(fig2, use_container_width=True)
            
            st.subheader("Source Statistics")
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No source data available yet")
            
    except Exception as e:
        st.error(f"Error loading sources: {str(e)}")

def show_categories():
    """Categories page"""
    st.subheader("📂 Categories Analysis")
    
    try:
        conn = get_db_connection()
        
        # Articles by category
        df = pd.read_sql("""
            SELECT 
                c.category_name,
                COUNT(fa.article_id) as article_count,
                AVG(fa.word_count) as avg_words,
                ROUND(100.0 * COUNT(fa.article_id) / SUM(COUNT(fa.article_id)) OVER (), 2) as percentage
            FROM fact_articles fa
            JOIN dim_category c ON fa.category_id = c.category_id
            GROUP BY c.category_name
            ORDER BY article_count DESC
        """, conn)
        
        if not df.empty:
            fig = px.sunburst(
                df,
                labels="category_name",
                values="article_count",
                title="Articles by Category"
            )
            st.plotly_chart(fig, use_container_width=True)
            
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No category data available yet")
            
    except Exception as e:
        st.error(f"Error loading categories: {str(e)}")

def show_quality():
    """Data Quality page"""
    st.subheader("✅ Data Quality Dashboard")
    
    try:
        conn = get_db_connection()
        
        # Quality metrics
        df = pd.read_sql("""
            SELECT 
                table_name,
                check_type,
                pass_rate,
                check_timestamp
            FROM quality_checks
            ORDER BY check_timestamp DESC
            LIMIT 20
        """, conn)
        
        if not df.empty:
            # Quality score gauge
            avg_pass_rate = df['pass_rate'].mean()
            
            fig = go.Figure(go.Indicator(
                mode="gauge+number+delta",
                value=avg_pass_rate,
                title="Overall Data Quality",
                delta={"reference": 95},
                gauge={
                    "axis": {"range": [0, 100]},
                    "bar": {"color": "darkblue"},
                    "steps": [
                        {"range": [0, 50], "color": "lightgray"},
                        {"range": [50, 75], "color": "yellow"},
                        {"range": [75, 100], "color": "lightgreen"}
                    ],
                    "threshold": {
                        "line": {"color": "red", "width": 4},
                        "thickness": 0.75,
                        "value": 90
                    }
                }
            ))
            
            st.plotly_chart(fig, use_container_width=True)
            
            # Quality checks table
            st.subheader("Recent Quality Checks")
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No quality checks available yet")
            
    except Exception as e:
        st.error(f"Error loading quality data: {str(e)}")

if __name__ == "__main__":
    main()
