"""
Sources Page - News Sources Analysis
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

def show_sources():
    """Sources page"""
    st.title("🌍 News Sources Analysis")
    st.markdown("Analyze article distribution and quality across news sources")
    
    conn = get_db_connection()
    
    try:
        # Overall source statistics
        st.subheader("📊 Source Overview")
        
        df = pd.read_sql("""
            SELECT 
                s.source_name,
                s.country_code,
                s.language,
                ss.total_articles,
                ss.avg_quality_score,
                ss.last_article_date,
                ss.active_status
            FROM analytics_source_stats ss
            JOIN dim_source s ON ss.source_id = s.source_id
            ORDER BY ss.total_articles DESC
        """, conn)
        
        if not df.empty:
            col1, col2 = st.columns(2)
            
            with col1:
                fig1 = px.pie(
                    df,
                    values="total_articles",
                    names="source_name",
                    title="Articles Distribution by Source",
                    hole=0.3
                )
                st.plotly_chart(fig1, use_container_width=True)
            
            with col2:
                fig2 = px.bar(
                    df,
                    x="source_name",
                    y="avg_quality_score",
                    title="Average Quality Score by Source",
                    color="active_status",
                    color_discrete_map={"Active": "green", "Inactive": "red"}
                )
                st.plotly_chart(fig2, use_container_width=True)
            
            st.dataframe(df, use_container_width=True)
        else:
            st.info("No source data available yet")
        
        # Source activity timeline
        st.subheader("📅 Source Activity Timeline")
        
        df_timeline = pd.read_sql("""
            SELECT 
                date,
                s.source_name,
                SUM(article_count) as daily_articles
            FROM analytics_daily_stats ds
            JOIN dim_source s ON ds.source_id = s.source_id
            WHERE date >= NOW() - INTERVAL '30 days'
            GROUP BY date, s.source_name
            ORDER BY date
        """, conn)
        
        if not df_timeline.empty:
            fig = px.line(
                df_timeline,
                x="date",
                y="daily_articles",
                color="source_name",
                title="Daily Article Count by Source (Last 30 Days)",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Category distribution by source
        st.subheader("📂 Category Distribution by Source")
        
        source_select = st.selectbox(
            "Select Source",
            df['source_name'].tolist() if not df.empty else []
        )
        
        if source_select:
            df_category = pd.read_sql("""
                SELECT 
                    c.category_name,
                    SUM(ds.article_count) as total_articles,
                    AVG(ds.avg_word_count) as avg_words
                FROM analytics_daily_stats ds
                JOIN dim_source s ON ds.source_id = s.source_id
                JOIN dim_category c ON ds.category_id = c.category_id
                WHERE s.source_name = %s
                GROUP BY c.category_name
                ORDER BY total_articles DESC
            """, conn, params=[source_select])
            
            if not df_category.empty:
                fig = px.sunburst(
                    df_category,
                    path=["category_name"],
                    values="total_articles",
                    title=f"Category Distribution for {source_select}"
                )
                st.plotly_chart(fig, use_container_width=True)
                
                st.dataframe(df_category, use_container_width=True)
        
    except Exception as e:
        st.error(f"Error loading sources: {str(e)}")

if __name__ == "__main__":
    show_sources()
