"""
Real-time Streamlit dashboard showing live e-commerce analytics
from the Kafka + Spark Streaming pipeline.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
import os
from datetime import datetime, timedelta
import time

st.set_page_config(
    page_title="E-Commerce Real-Time Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "user": os.getenv("DB_USER", "streaming"),
    "password": os.getenv("DB_PASSWORD", "streaming"),
    "database": os.getenv("DB_NAME", "ecommerce_analytics"),
}


@st.cache_resource
def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def query_df(sql: str) -> pd.DataFrame:
    with get_connection() as conn:
        return pd.read_sql(sql, conn)


def get_revenue_by_category(minutes_back: int = 60) -> pd.DataFrame:
    return query_df(f"""
        SELECT category,
               SUM(total_revenue) as revenue,
               SUM(order_count) as orders,
               AVG(avg_order_value) as aov
        FROM revenue_metrics
        WHERE window_start >= NOW() - INTERVAL '{minutes_back} minutes'
        GROUP BY category
        ORDER BY revenue DESC
    """)


def get_revenue_timeseries(minutes_back: int = 60) -> pd.DataFrame:
    return query_df(f"""
        SELECT window_start, SUM(total_revenue) as revenue, SUM(order_count) as orders
        FROM revenue_metrics
        WHERE window_start >= NOW() - INTERVAL '{minutes_back} minutes'
        GROUP BY window_start
        ORDER BY window_start
    """)


def get_top_pages(minutes_back: int = 30) -> pd.DataFrame:
    return query_df(f"""
        SELECT page,
               SUM(view_count) as views,
               SUM(unique_users) as unique_users
        FROM page_view_metrics
        WHERE window_start >= NOW() - INTERVAL '{minutes_back} minutes'
        GROUP BY page
        ORDER BY views DESC
        LIMIT 10
    """)


def get_revenue_by_country(minutes_back: int = 60) -> pd.DataFrame:
    return query_df(f"""
        SELECT country, SUM(total_revenue) as revenue
        FROM revenue_metrics
        WHERE window_start >= NOW() - INTERVAL '{minutes_back} minutes'
        GROUP BY country
        ORDER BY revenue DESC
    """)


# ---- Dashboard layout ----
st.title("🛒 E-Commerce Real-Time Analytics")
st.caption(f"Live data from Kafka + Spark Streaming · Last refreshed: {datetime.now().strftime('%H:%M:%S')}")

col1, col2, col3, col4 = st.columns(4)

try:
    rev_df = get_revenue_by_category()
    total_rev = rev_df["revenue"].sum() if not rev_df.empty else 0
    total_orders = rev_df["orders"].sum() if not rev_df.empty else 0
    avg_aov = rev_df["aov"].mean() if not rev_df.empty else 0

    col1.metric("💰 Revenue (1h)", f"${total_rev:,.0f}")
    col2.metric("📦 Orders (1h)", f"{int(total_orders):,}")
    col3.metric("🛍️ Avg Order Value", f"${avg_aov:.2f}")
    col4.metric("🏷️ Categories", len(rev_df))

    # Row 2: Revenue by category + timeseries
    col_left, col_right = st.columns([1, 2])

    with col_left:
        st.subheader("Revenue by Category")
        if not rev_df.empty:
            fig = px.pie(rev_df, values="revenue", names="category",
                        color_discrete_sequence=px.colors.qualitative.Set3)
            fig.update_layout(height=300, margin=dict(t=0, b=0))
            st.plotly_chart(fig, use_container_width=True)

    with col_right:
        st.subheader("Revenue Over Time (5-min windows)")
        ts_df = get_revenue_timeseries()
        if not ts_df.empty:
            fig = px.area(ts_df, x="window_start", y="revenue",
                         color_discrete_sequence=["#636EFA"])
            fig.update_layout(height=300, margin=dict(t=0, b=0),
                             xaxis_title="", yaxis_title="Revenue ($)")
            st.plotly_chart(fig, use_container_width=True)

    # Row 3: Page views + country map
    col_pages, col_map = st.columns([1, 1])

    with col_pages:
        st.subheader("Top Pages (30 min)")
        pages_df = get_top_pages()
        if not pages_df.empty:
            fig = px.bar(pages_df, x="views", y="page", orientation="h",
                        color="unique_users",
                        color_continuous_scale="Blues")
            fig.update_layout(height=300, margin=dict(t=0, b=0), yaxis_title="")
            st.plotly_chart(fig, use_container_width=True)

    with col_map:
        st.subheader("Revenue by Country (1h)")
        country_df = get_revenue_by_country()
        if not country_df.empty:
            fig = px.choropleth(country_df, locations="country",
                               color="revenue", locationmode="ISO-3166-1-alpha-2",
                               color_continuous_scale="Viridis")
            fig.update_layout(height=300, margin=dict(t=0, b=0, l=0, r=0))
            st.plotly_chart(fig, use_container_width=True)

except Exception as e:
    st.error(f"Could not connect to database: {e}")
    st.info("Make sure docker-compose services are running.")

# Auto-refresh every 10 seconds
time.sleep(10)
st.rerun()
