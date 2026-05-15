"""
Trends Page - Trending Topics Analysis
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

def show_trends():
    """Trends page"""
    st.title("🔥 Trending Topics")
    st.markdown("Analyze trending topics and keywords across all news sources")
    
    conn = get_db_connection()
    
    # Date filter
    col1, col2 = st.columns(2)
    with col1:
        start_date = st.date_input("Start Date", pd.Timestamp.now() - pd.Timedelta(days=7))
    with col2:
        end_date = st.date_input("End Date", pd.Timestamp.now())
    
    try:
        # Top Keywords
        st.subheader("📊 Top Trending Keywords")
        
        df = pd.read_sql("""
            SELECT 
                keyword,
                SUM(frequency) as total_frequency,
                AVG(trend_score) as avg_trend_score,
                COUNT(DISTINCT source_id) as source_count
            FROM analytics_trending_topics
            WHERE date >= %s AND date <= %s
            GROUP BY keyword
            ORDER BY total_frequency DESC
            LIMIT 20
        """, conn, params=[start_date, end_date])
        
        if not df.empty:
            fig = px.bar(
                df.head(10),
                x="total_frequency",
                y="keyword",
                orientation="h",
                title="Top 10 Trending Keywords",
                color="avg_trend_score",
                color_continuous_scale="Viridis"
            )
            st.plotly_chart(fig, use_container_width=True)
            
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No trends data available for the selected period")
        
        # Trend Evolution
        st.subheader("📈 Trend Evolution Over Time")
        
        df_time = pd.read_sql("""
            SELECT 
                date,
                keyword,
                frequency,
                trend_score
            FROM analytics_trending_topics
            WHERE date >= %s AND date <= %s
                AND keyword IN (SELECT keyword FROM analytics_trending_topics GROUP BY keyword ORDER BY SUM(frequency) DESC LIMIT 5)
            ORDER BY date, frequency DESC
        """, conn, params=[start_date, end_date])
        
        if not df_time.empty:
            fig = px.line(
                df_time,
                x="date",
                y="frequency",
                color="keyword",
                title="Trend Evolution of Top 5 Keywords",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Source-specific trends
        st.subheader("🌍 Trends by Source")
        
        source_filter = st.multiselect(
            "Select Sources",
            ["Hespress", "CNN", "BBC", "Reuters", "Al Jazeera", "Akhbarona", "Lakome", "Barlamane"],
            default=["Hespress", "CNN"]
        )
        
        if source_filter:
            df_source = pd.read_sql("""
                SELECT 
                    s.source_name,
                    t.keyword,
                    SUM(t.frequency) as total_frequency
                FROM analytics_trending_topics t
                JOIN dim_source s ON t.source_id = s.source_id
                WHERE t.date >= %s AND t.date <= %s
                    AND s.source_name = ANY(%s)
                GROUP BY s.source_name, t.keyword
                ORDER BY s.source_name, total_frequency DESC
            """, conn, params=[start_date, end_date, source_filter])
            
            if not df_source.empty:
                for source in source_filter:
                    source_data = df_source[df_source['source_name'] == source].head(10)
                    if not source_data.empty:
                        st.write(f"**{source}**")
                        fig = px.bar(
                            source_data,
                            x="total_frequency",
                            y="keyword",
                            orientation="h",
                            title=f"Top Trends in {source}"
                        )
                        st.plotly_chart(fig, use_container_width=True)
        
    except Exception as e:
        st.error(f"Error loading trends: {str(e)}")

if __name__ == "__main__":
    show_trends()
