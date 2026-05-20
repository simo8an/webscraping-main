"""
Modern Streamlit dashboard for the news pipeline.
Reads data directly from MinIO via the Python client — no Spark needed.
Run: streamlit run visualization/dashboard.py
"""

import io
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ingestion.storage import list_objects, get_minio_client

st.set_page_config(
    page_title="News Pipeline Dashboard",
    layout="wide",
    initial_sidebar_state="expanded",
    menu_items={
        "About": "Modern News Pipeline Analytics Dashboard"
    }
)

# ─── Custom CSS for Modern Design ───
st.markdown("""
<style>
    :root {
        --primary-color: #6366f1;
        --secondary-color: #ec4899;
        --success-color: #10b981;
        --warning-color: #f59e0b;
        --danger-color: #ef4444;
        --dark-bg: #0f172a;
        --light-bg: #f8fafc;
    }
    
    .main {
        padding: 0rem 1rem;
    }
    
    /* Header Styling */
    .header-container {
        text-align: center;
        padding: 2rem 0 1rem 0;
        background: linear-gradient(135deg, #6366f1 0%, #ec4899 100%);
        border-radius: 12px;
        color: white;
        margin-bottom: 2rem;
    }
    
    .header-container h1 {
        font-size: 2.5rem;
        font-weight: 800;
        margin: 0;
        text-shadow: 2px 2px 4px rgba(0,0,0,0.2);
    }
    
    .header-container p {
        font-size: 1rem;
        margin: 0.5rem 0 0 0;
        opacity: 0.9;
    }
    
    /* Metric Cards */
    .metric-card {
        background: linear-gradient(135deg, #ffffff 0%, #f8fafc 100%);
        border: 2px solid #e2e8f0;
        border-radius: 12px;
        padding: 1.5rem;
        box-shadow: 0 4px 6px rgba(0, 0, 0, 0.07);
        transition: all 0.3s ease;
    }
    
    .metric-card:hover {
        transform: translateY(-4px);
        box-shadow: 0 12px 16px rgba(0, 0, 0, 0.1);
        border-color: #6366f1;
    }
    
    /* Section Headers */
    .section-header {
        font-size: 1.5rem;
        font-weight: 700;
        color: #1e293b;
        margin: 2rem 0 1rem 0;
        padding-bottom: 0.75rem;
        border-bottom: 3px solid #6366f1;
    }
    
    /* Sidebar Styling */
    .sidebar-content {
        padding: 1rem 0;
    }
    
    /* Expander styling */
    .streamlit-expanderHeader {
        background-color: #f1f5f9;
        border-radius: 8px;
    }
</style>
""", unsafe_allow_html=True)

# ─── Header ───
st.markdown("""
<div class="header-container">
    <h1>📊 News Pipeline Dashboard</h1>
    <p>Real-time News Analytics & Data Lake Monitoring</p>
</div>
""", unsafe_allow_html=True)


@st.cache_data(ttl=300)
def load_bronze_data():
    """Load Bronze JSON articles directly from MinIO (no Spark)."""
    client = get_minio_client()
    bronze_bucket = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")

    if not client.bucket_exists(bronze_bucket):
        return pd.DataFrame()

    objects = list_objects(bronze_bucket, prefix="")
    json_objects = [o for o in objects if o.endswith(".json")]

    if not json_objects:
        return pd.DataFrame()

    articles = []
    for key in json_objects:
        try:
            response = client.get_object(bronze_bucket, key)
            data = json.loads(response.read().decode("utf-8"))
            response.close()
            response.release_conn()
            articles.append(data)
        except Exception:
            continue

    if not articles:
        return pd.DataFrame()

    return pd.DataFrame(articles)


@st.cache_data(ttl=300)
def load_silver_data():
    """Load Silver Parquet files directly from MinIO (no Spark)."""
    client = get_minio_client()
    silver_bucket = os.environ.get("MINIO_BUCKET_SILVER", "silver")

    if not client.bucket_exists(silver_bucket):
        return pd.DataFrame()

    objects = list_objects(silver_bucket, prefix="")
    parquet_objects = [o for o in objects if o.endswith(".parquet")]

    if not parquet_objects:
        return pd.DataFrame()

    dfs = []
    for key in parquet_objects:
        try:
            response = client.get_object(silver_bucket, key)
            data = response.read()
            response.close()
            response.release_conn()
            df = pd.read_parquet(io.BytesIO(data), engine="pyarrow")
            dfs.append(df)
        except Exception:
            continue

    if not dfs:
        return pd.DataFrame()

    return pd.concat(dfs, ignore_index=True)


@st.cache_data(ttl=300)
def load_gold_data(table_name):
    """Load a Gold Parquet table directly from MinIO (no Spark)."""
    client = get_minio_client()
    gold_bucket = os.environ.get("MINIO_BUCKET_GOLD", "gold")

    if not client.bucket_exists(gold_bucket):
        return pd.DataFrame()

    objects = list_objects(gold_bucket, prefix=table_name)
    parquet_objects = [o for o in objects if o.endswith(".parquet")]

    if not parquet_objects:
        return pd.DataFrame()

    dfs = []
    for key in parquet_objects:
        try:
            response = client.get_object(gold_bucket, key)
            data = response.read()
            response.close()
            response.release_conn()
            df = pd.read_parquet(io.BytesIO(data), engine="pyarrow")
            dfs.append(df)
        except Exception:
            continue

    if not dfs:
        return pd.DataFrame()

    return pd.concat(dfs, ignore_index=True)


def load_governance_data():
    """Load governance lineage data."""
    lineage_dir = os.environ.get("LINEAGE_DIR", "/opt/airflow/data/governance")
    records = []
    if os.path.exists(lineage_dir):
        for f in sorted(os.listdir(lineage_dir)):
            if f.startswith("lineage_") and f.endswith(".json"):
                with open(os.path.join(lineage_dir, f)) as fp:
                    records.append(json.load(fp))
    return records


def count_bucket_objects(bucket_name):
    """Count objects in a MinIO bucket."""
    client = get_minio_client()
    if not client.bucket_exists(bucket_name):
        return 0
    objects = list_objects(bucket_name, prefix="")
    return len([o for o in objects if not o.endswith("/") and not o.endswith("_SUCCESS")])


# ─── Data Layer Summary ───
st.markdown('<div class="section-header">🏗️ Data Lake Overview</div>', unsafe_allow_html=True)

col1, col2, col3 = st.columns(3, gap="medium")
with col1:
    bronze_count = count_bucket_objects("bronze")
    with st.container():
        st.markdown(f"""
        <div class="metric-card">
            <div style="color: #6366f1; font-size: 2rem; font-weight: bold;">🟤 {bronze_count}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Raw Articles (Bronze)</div>
        </div>
        """, unsafe_allow_html=True)

with col2:
    silver_count = count_bucket_objects("silver")
    with st.container():
        st.markdown(f"""
        <div class="metric-card">
            <div style="color: #ec4899; font-size: 2rem; font-weight: bold;">🟪 {silver_count}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Cleaned Files (Silver)</div>
        </div>
        """, unsafe_allow_html=True)

with col3:
    gold_count = count_bucket_objects("gold")
    with st.container():
        st.markdown(f"""
        <div class="metric-card">
            <div style="color: #f59e0b; font-size: 2rem; font-weight: bold;">🟨 {gold_count}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Analytics (Gold)</div>
        </div>
        """, unsafe_allow_html=True)

# ─── Sidebar ───
st.sidebar.markdown("---")
st.sidebar.markdown('<div style="font-size: 1.2rem; font-weight: bold; color: #6366f1;">⚙️ Filters & Settings</div>', unsafe_allow_html=True)
st.sidebar.markdown("---")

source_filter = st.sidebar.multiselect(
    "📰 Select Sources",
    ["BBC", "CNN"],
    default=["BBC", "CNN"],
)

data_layer = st.sidebar.radio(
    "📊 Data Layer",
    ["Bronze", "Silver"],
    index=0,
    help="Bronze = Raw data | Silver = Cleaned & deduplicated"
)

st.sidebar.markdown("---")
st.sidebar.markdown("""
<div style="font-size: 0.85rem; color: #64748b; text-align: center;">
    <p>💡 <strong>Tip:</strong> Data refreshes every 5 minutes</p>
</div>
""", unsafe_allow_html=True)

# ─── Main content ───
if data_layer == "Bronze":
    df = load_bronze_data()
else:
    df = load_silver_data()

if not df.empty and "source" in df.columns:
    df = df[df["source"].str.upper().isin([s.upper() for s in source_filter])]

if not df.empty:
    # Metrics Section
    st.markdown('<div class="section-header">📈 Key Metrics</div>', unsafe_allow_html=True)
    metric_col1, metric_col2, metric_col3 = st.columns(3, gap="medium")
    
    with metric_col1:
        st.markdown(f"""
        <div class="metric-card" style="border-left: 4px solid #6366f1;">
            <div style="color: #6366f1; font-size: 2.5rem; font-weight: bold;">{len(df):,}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Total Articles</div>
        </div>
        """, unsafe_allow_html=True)
    
    with metric_col2:
        if "word_count" in df.columns:
            avg_words = df['word_count'].mean()
        elif "content" in df.columns:
            avg_words = df["content"].str.split().str.len().mean()
        else:
            avg_words = 0
        
        st.markdown(f"""
        <div class="metric-card" style="border-left: 4px solid #ec4899;">
            <div style="color: #ec4899; font-size: 2.5rem; font-weight: bold;">{avg_words:.0f}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Avg Words/Article</div>
        </div>
        """, unsafe_allow_html=True)
    
    with metric_col3:
        if "source" in df.columns:
            sources = df["source"].nunique()
        else:
            sources = 0
        
        st.markdown(f"""
        <div class="metric-card" style="border-left: 4px solid #10b981;">
            <div style="color: #10b981; font-size: 2.5rem; font-weight: bold;">{sources}</div>
            <div style="color: #64748b; font-size: 0.9rem; margin-top: 0.5rem;">Active Sources</div>
        </div>
        """, unsafe_allow_html=True)

    # Charts Section
    st.markdown('<div class="section-header">📊 Analytics & Visualizations</div>', unsafe_allow_html=True)
    
    # Articles by Source
    if "source" in df.columns:
        with st.container():
            col_chart1, col_chart2 = st.columns(2)
            with col_chart1:
                st.markdown('<div style="font-weight: 600; color: #1e293b; margin-bottom: 1rem;">Distribution by Source</div>', unsafe_allow_html=True)
                fig = px.histogram(df, x="source", 
                    title="",
                    color="source",
                    color_discrete_sequence=["#6366f1", "#ec4899"],
                    barmode="group"
                )
                fig.update_layout(
                    showlegend=False,
                    hovermode='x unified',
                    plot_bgcolor='rgba(248,250,252,0.5)',
                    paper_bgcolor='white',
                    font=dict(family="Arial", size=12, color="#1e293b"),
                    xaxis_title="",
                    yaxis_title="Count",
                    margin=dict(l=0, r=0, t=0, b=0)
                )
                fig.update_traces(marker_line_color='rgba(0,0,0,0)')
                st.plotly_chart(fig, use_container_width=True)
            
            # Word Count Distribution
            with col_chart2:
                if "word_count" in df.columns and "source" in df.columns:
                    st.markdown('<div style="font-weight: 600; color: #1e293b; margin-bottom: 1rem;">Word Count by Source</div>', unsafe_allow_html=True)
                    fig = px.box(df, x="source", y="word_count", 
                        title="",
                        color="source",
                        color_discrete_sequence=["#6366f1", "#ec4899"]
                    )
                    fig.update_layout(
                        showlegend=False,
                        hovermode='x unified',
                        plot_bgcolor='rgba(248,250,252,0.5)',
                        paper_bgcolor='white',
                        font=dict(family="Arial", size=12, color="#1e293b"),
                        xaxis_title="",
                        yaxis_title="Word Count",
                        margin=dict(l=0, r=0, t=0, b=0)
                    )
                    st.plotly_chart(fig, use_container_width=True)

    # Category Distribution
    if "category" in df.columns and "source" in df.columns:
        st.markdown('<div style="font-weight: 600; color: #1e293b; margin-bottom: 1rem; margin-top: 1.5rem;">📂 Articles by Category</div>', unsafe_allow_html=True)
        cat_counts = df.groupby(["category", "source"]).size().reset_index(name="count")
        fig = px.bar(cat_counts, x="category", y="count", color="source",
            title="",
            color_discrete_sequence=["#6366f1", "#ec4899"]
        )
        fig.update_layout(
            hovermode='x unified',
            plot_bgcolor='rgba(248,250,252,0.5)',
            paper_bgcolor='white',
            font=dict(family="Arial", size=12, color="#1e293b"),
            xaxis_title="Category",
            yaxis_title="Count",
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="right",
                x=1
            ),
            margin=dict(l=0, r=0, t=30, b=0)
        )
        st.plotly_chart(fig, use_container_width=True)

    # Data Preview
    st.markdown('<div class="section-header">🔍 Data Preview</div>', unsafe_allow_html=True)
    st.markdown(f'<div style="font-size: 0.9rem; color: #64748b; margin-bottom: 1rem;">Showing first 50 articles from {data_layer} layer</div>', unsafe_allow_html=True)
    display_cols = [c for c in ["title", "source", "category", "word_count", "language", "published_at"] if c in df.columns]
    
    # Custom dataframe styling
    styled_df = df[display_cols].head(50).style.set_properties(**{
        'background-color': '#f8fafc',
        'color': '#1e293b',
        'border-color': '#e2e8f0'
    }).highlight_null(null_color='#fecaca')
    st.dataframe(styled_df, use_container_width=True, height=300)
else:
    st.info("📭 No data available. Trigger the `news_batch_pipeline` DAG in Airflow to populate data.")

# ─── Gold Analytics ───
st.markdown('<div class="section-header">✨ Gold Analytics (Aggregated Tables)</div>', unsafe_allow_html=True)
st.markdown('<div style="font-size: 0.9rem; color: #64748b; margin-bottom: 1.5rem;">Advanced analytics & insights from processed data</div>', unsafe_allow_html=True)

gold_tables = {
    "articles_per_day": ("📅", "Articles per day by source"),
    "articles_per_source": ("📡", "Total articles and avg word count per source"),
    "articles_per_category": ("🏷️", "Articles by category and source"),
    "top_keywords": ("🔑", "Top keywords extracted from article content"),
}

for table_name, (icon, description) in gold_tables.items():
    gold_df = load_gold_data(table_name)
    with st.expander(f"{icon} {table_name}" + (f" ({len(gold_df)} rows)" if not gold_df.empty else ""), expanded=False):
        if not gold_df.empty:
            # Custom styling for gold data
            st.dataframe(
                gold_df.head(100).style.set_properties(**{
                    'background-color': '#fffaeb',
                    'color': '#1e293b',
                }).highlight_null(null_color='#fee2e2'),
                use_container_width=True,
                height=400
            )
        else:
            st.info(f"⏳ No data yet. Run the Silver to Gold pipeline to populate this table.")

# ─── Pipeline Runs / Governance ───
st.markdown('<div class="section-header">🔗 Pipeline Lineage & Governance</div>', unsafe_allow_html=True)
st.markdown('<div style="font-size: 0.9rem; color: #64748b; margin-bottom: 1.5rem;">Data lineage and pipeline execution history</div>', unsafe_allow_html=True)

lineage = load_governance_data()
if lineage:
    st.markdown('<div style="font-weight: 600; color: #1e293b; margin-bottom: 1rem;">📜 Recent Pipeline Runs (Last 5)</div>', unsafe_allow_html=True)
    for i, record in enumerate(lineage[-5:], 1):
        with st.container():
            col_num, col_data = st.columns([0.5, 9.5])
            with col_num:
                st.markdown(f'<div style="background: #6366f1; color: white; padding: 0.5rem; border-radius: 50%; text-align: center; font-weight: bold; margin-top: 0.5rem;">{i}</div>', unsafe_allow_html=True)
            with col_data:
                st.json(record)
else:
    st.info("📭 No lineage data yet. Lineage is recorded when DAGs run through Airflow.")

# ─── Footer ───
st.markdown("---")
st.markdown("""
<div style="text-align: center; color: #94a3b8; font-size: 0.85rem; padding: 1rem 0;">
    <p>🚀 <strong>News Pipeline Dashboard</strong> | Powered by Streamlit, MinIO & Airflow</p>
    <p>Last updated: Real-time data with 5-minute cache</p>
</div>
""", unsafe_allow_html=True)