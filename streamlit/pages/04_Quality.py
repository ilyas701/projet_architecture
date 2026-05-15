"""
Quality Page - Data Quality Dashboard
"""
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine, text
import os
from datetime import datetime, timedelta

@st.cache_data
def get_db_connection():
    """Create database connection"""
    db_url = f"postgresql://{os.getenv('POSTGRES_USER', 'admin')}:{os.getenv('POSTGRES_PASSWORD', 'admin')}@{os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', 5432)}/{os.getenv('POSTGRES_DB', 'news_dw')}"
    return create_engine(db_url)

def show_quality():
    """Quality page"""
    st.title("✅ Data Quality Dashboard")
    st.markdown("Monitor data quality metrics and validation results")
    
    conn = get_db_connection()
    
    try:
        # Overall quality score
        st.subheader("📊 Overall Data Quality Score")
        
        df = pd.read_sql("""
            SELECT 
                check_type,
                AVG(pass_rate) as avg_pass_rate,
                COUNT(*) as check_count,
                MAX(check_timestamp) as last_check
            FROM quality_checks
            WHERE check_timestamp >= NOW() - INTERVAL '7 days'
            GROUP BY check_type
            ORDER BY avg_pass_rate DESC
        """, conn)
        
        if not df.empty:
            avg_pass_rate = df['avg_pass_rate'].mean()
            
            col1, col2, col3, col4 = st.columns(4)
            
            with col1:
                st.metric("Overall Quality", f"{avg_pass_rate:.1f}%")
            
            with col2:
                st.metric("Total Checks", df['check_count'].sum())
            
            with col3:
                st.metric("Last Check", df['last_check'].max().strftime("%Y-%m-%d %H:%M"))
            
            with col4:
                st.metric("Check Types", len(df))
            
            # Quality gauge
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
        
        # Quality by check type
        st.subheader("📋 Quality by Check Type")
        
        fig = px.bar(
            df,
            x="check_type",
            y="avg_pass_rate",
            title="Average Pass Rate by Check Type",
            color="avg_pass_rate",
            color_continuous_scale="RdYlGn"
        )
        st.plotly_chart(fig, use_container_width=True)
        
        # Recent quality checks
        st.subheader("🕐 Recent Quality Checks")
        
        df_recent = pd.read_sql("""
            SELECT 
                table_name,
                check_type,
                check_name,
                pass_rate,
                total_records,
                failed_records,
                check_timestamp
            FROM quality_checks
            ORDER BY check_timestamp DESC
            LIMIT 50
        """, conn)
        
        if not df_recent.empty:
            st.dataframe(df_recent, use_container_width=True)
        
        # Quality trend over time
        st.subheader("📈 Quality Trend Over Time")
        
        df_trend = pd.read_sql("""
            SELECT 
                DATE(check_timestamp) as check_date,
                check_type,
                AVG(pass_rate) as avg_pass_rate
            FROM quality_checks
            WHERE check_timestamp >= NOW() - INTERVAL '30 days'
            GROUP BY check_date, check_type
            ORDER BY check_date
        """, conn)
        
        if not df_trend.empty:
            fig = px.line(
                df_trend,
                x="check_date",
                y="avg_pass_rate",
                color="check_type",
                title="Quality Trend Over Time (Last 30 Days)",
                markers=True
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Quality by table
        st.subheader("🗂️ Quality by Table")
        
        df_table = pd.read_sql("""
            SELECT 
                table_name,
                check_type,
                AVG(pass_rate) as avg_pass_rate,
                COUNT(*) as check_count,
                SUM(failed_records) as total_failed
            FROM quality_checks
            WHERE check_timestamp >= NOW() - INTERVAL '7 days'
            GROUP BY table_name, check_type
            ORDER BY table_name, avg_pass_rate DESC
        """, conn)
        
        if not df_table.empty:
            fig = px.bar(
                df_table,
                x="table_name",
                y="avg_pass_rate",
                color="check_type",
                title="Quality Metrics by Table",
                barmode="group"
            )
            st.plotly_chart(fig, use_container_width=True)
        
    except Exception as e:
        st.error(f"Error loading quality data: {str(e)}")

if __name__ == "__main__":
    show_quality()
