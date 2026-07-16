"""
Keyword Analysis Dashboard Page
================================

Analyzes high-frequency keywords and topics extracted from social media content.
"""

import os
import sys
import pandas as pd
import streamlit as st
import plotly.express as px
from datetime import datetime, timedelta

# Add project root to sys.path to resolve imports
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from config.config import get_settings
from sql.database import get_engine

# Page Settings
st.set_page_config(page_title="Keyword Analysis - Tesla Sentiment Monitor", page_icon="🏷️", layout="wide")

# Styling
st.markdown("""
    <style>
        .main {
            background-color: #0F172A;
            color: #F8FAF8;
        }
        .cloud-container {
            background-color: #1E293B;
            padding: 30px;
            border-radius: 10px;
            border: 1px solid #334155;
            text-align: center;
            line-height: 2.5;
            margin-bottom: 25px;
        }
        .cloud-tag {
            display: inline-block;
            margin: 5px 15px;
            font-family: 'Courier New', monospace;
            font-weight: bold;
            transition: transform 0.2s;
        }
        .cloud-tag:hover {
            transform: scale(1.15);
            cursor: pointer;
        }
    </style>
""", unsafe_allow_html=True)

engine = get_engine()

# Mock fallback generator
def generate_mock_keyword_stats():
    keywords_data = [
        ("battery", "newsapi", 1247),
        ("tesla", "newsapi", 3891),
        ("autopilot", "newsapi", 892),
        ("electric", "newsapi", 1056),
        ("recall", "newsapi", 634),
        ("fsd", "hackernews", 745),
        ("musk", "hackernews", 1521),
        ("cybertruck", "hackernews", 610),
        ("model y", "newsapi", 543),
        ("range", "newsapi", 480),
        ("earnings", "newsapi", 390),
        ("charging", "hackernews", 412),
        ("stocks", "hackernews", 512),
        ("supercharger", "newsapi", 318),
        ("valuation", "hackernews", 215)
    ]
    
    mock_records = []
    today = datetime.now().date()
    for kw, src, freq in keywords_data:
        # distribute frequency over the last few days
        for i in range(5):
            mock_records.append({
                "keyword": kw,
                "source": src,
                "date": today - timedelta(days=i),
                "frequency": int(freq / 5)
            })
            
    return pd.DataFrame(mock_records)

def load_keyword_stats():
    if engine is None:
        return generate_mock_keyword_stats(), True
    try:
        query = "SELECT * FROM keyword_statistics"
        df = pd.read_sql(query, con=engine)
        if df.empty:
            return generate_mock_keyword_stats(), True
        return df, False
    except Exception as e:
        return generate_mock_keyword_stats(), True

df, is_mock = load_keyword_stats()

st.title("🏷️ Keyword & Topic Analysis")
st.markdown("Identifies high-frequency terms, keyphrases, and conceptual trends in the brand dataset.")

if is_mock:
    st.info("💡 Showing demonstration fallback data. Run the Spark Batch job to compute keyword frequencies.")

# Aggregate keywords across date range
total_keyword_freq = df.groupby('keyword')['frequency'].sum().reset_index()
top_keywords = total_keyword_freq.sort_values(by='frequency', ascending=False).head(15)

# Render HTML Word Cloud Simulation
st.subheader("Semantic Topic Cloud")
st.markdown("*Hover over keywords to inspect density. Sized by frequency.*")

cloud_html = '<div class="cloud-container">'
# Normalize sizes for word cloud tags
max_freq = top_keywords['frequency'].max()
min_freq = top_keywords['frequency'].min()
freq_range = max_freq - min_freq if max_freq != min_freq else 1

colors = ["#38BDF8", "#10B981", "#F59E0B", "#A78BFA", "#F472B6", "#FB7185", "#60A5FA"]

for idx, row in enumerate(top_keywords.itertuples()):
    # Calculate scale factor for font size
    scale = (row.frequency - min_freq) / freq_range
    font_size = int(14 + scale * 26)  # range from 14px to 40px
    color = colors[idx % len(colors)]
    cloud_html += f'<span class="cloud-tag" style="font-size: {font_size}px; color: {color};" title="Frequency: {row.frequency}">{row.keyword}</span>'
cloud_html += '</div>'

st.markdown(cloud_html, unsafe_allow_html=True)

# Layout for Bar Chart and Data Table
layout_col1, layout_col2 = st.columns([2, 1])

with layout_col1:
    st.subheader("Top 15 Keywords Frequency")
    fig = px.bar(
        top_keywords,
        x='frequency',
        y='keyword',
        orientation='h',
        labels={'frequency': 'Occurrence Frequency', 'keyword': 'Keyword'},
        color='frequency',
        color_continuous_scale=px.colors.sequential.Viridis
    )
    fig.update_layout(
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font_color='#F8FAF8',
        xaxis=dict(showgrid=True, gridcolor='#334155'),
        yaxis=dict(autorange="reversed"), # Top word on top
        margin=dict(t=10, b=10, l=10, r=10)
    )
    st.plotly_chart(fig, use_container_width=True)

with layout_col2:
    st.subheader("Keyword Distribution Table")
    st.dataframe(
        top_keywords.rename(columns={'keyword': 'Keyword', 'frequency': 'Total Frequency'}),
        use_container_width=True,
        hide_index=True
    )
