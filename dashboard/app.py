"""
Streamlit Main Dashboard Application
====================================

Home page for the Social Media Sentiment Analysis Dashboard.
Provides high-level KPIs, real-time sentiment distribution, and the latest posts feed.
"""

import os
import sys
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta

# Add project root to sys.path to resolve imports
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from config.config import get_settings
from sql.database import get_engine, init_db

# Page Config
st.set_page_config(
    page_title="Tesla Sentiment Monitor",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom premium styling
st.markdown("""
    <style>
        .main {
            background-color: #0F172A;
            color: #F8FAF8;
        }
        .stMetric {
            background-color: #1E293B;
            padding: 15px;
            border-radius: 10px;
            border: 1px solid #334155;
        }
        .post-card {
            background-color: #1E293B;
            padding: 20px;
            border-radius: 10px;
            margin-bottom: 15px;
            border-left: 5px solid #64748B;
        }
        .post-card-positive {
            border-left: 5px solid #10B981;
        }
        .post-card-negative {
            border-left: 5px solid #EF4444;
        }
        .post-card-neutral {
            border-left: 5px solid #F59E0B;
        }
        .source-badge {
            background-color: #334155;
            color: #F8FAF8;
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 11px;
            font-weight: bold;
        }
    </style>
""", unsafe_allow_html=True)

# Ensure database is initialized
@st.cache_resource
def setup_database():
    try:
        init_db()
        return get_engine()
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        return None

engine = setup_database()

# Mock fallback generator for empty DB
def generate_mock_live_posts():
    return pd.DataFrame([
        {
            "id": "1",
            "source": "newsapi",
            "title": "Tesla's New Battery Breakthrough Promises 1,000 Mile Range",
            "content": "Tesla is introducing new cells that could revolutionize EV storage capabilities. Experts believe it will lead to massive cost reductions.",
            "sentiment": "Positive",
            "sentiment_score": 0.9452,
            "published_at": datetime.now() - timedelta(minutes=5),
            "url": "https://example.com/news1",
            "keywords": ["battery", "range", "breakthrough"]
        },
        {
            "id": "2",
            "source": "hackernews",
            "title": "Why Autopilot's recent update feels smoother",
            "content": "Just got the FSD Beta v12 update and the lane changes are significantly better. Feels more human than before.",
            "sentiment": "Positive",
            "sentiment_score": 0.8921,
            "published_at": datetime.now() - timedelta(minutes=15),
            "url": "https://example.com/hn2",
            "keywords": ["autopilot", "fsd", "update"]
        },
        {
            "id": "3",
            "source": "newsapi",
            "title": "Tesla Recalls 500k Vehicles Over Rear-View Camera Issue",
            "content": "A voluntary recall was issued today to fix a trunk harness issue that causes flickering on the screen.",
            "sentiment": "Negative",
            "sentiment_score": 0.7812,
            "published_at": datetime.now() - timedelta(minutes=30),
            "url": "https://example.com/news3",
            "keywords": ["recall", "camera", "vehicles"]
        },
        {
            "id": "4",
            "source": "hackernews",
            "title": "Tesla Gigafactory Texas reaches new production targets",
            "content": "Production line efficiency has improved by 15%. Model Y output is higher than ever.",
            "sentiment": "Positive",
            "sentiment_score": 0.8524,
            "published_at": datetime.now() - timedelta(hours=1),
            "url": "https://example.com/hn4",
            "keywords": ["production", "texas", "factory"]
        },
        {
            "id": "5",
            "source": "newsapi",
            "title": "Analysts debate Tesla stock valuation ahead of earnings",
            "content": "Some analysts see a major upside based on energy storage sales, while others worry about auto gross margins.",
            "sentiment": "Neutral",
            "sentiment_score": 0.5412,
            "published_at": datetime.now() - timedelta(hours=2),
            "url": "https://example.com/news5",
            "keywords": ["stock", "earnings", "valuation"]
        }
    ])

def load_data():
    if engine is None:
        return generate_mock_live_posts(), True
    try:
        query = "SELECT * FROM live_posts ORDER BY published_at DESC LIMIT 50"
        df = pd.read_sql(query, con=engine)
        if df.empty:
            return generate_mock_live_posts(), True
        return df, False
    except Exception as e:
        logger = st.error(f"Error loading database records: {e}. Displaying demonstration fallback data.")
        return generate_mock_live_posts(), True

# Load data
df, is_mock = load_data()

# App Header
st.title("⚡ Tesla Sentiment Monitor")
st.markdown("Real-time brand perception tracking and sentiment analysis pipeline.")

if is_mock:
    st.info("💡 Showing demonstration fallback data. Start the streaming pipeline to ingest live records.")

# High Level KPIs
total_posts = len(df)
positive_count = len(df[df['sentiment'] == 'Positive'])
negative_count = len(df[df['sentiment'] == 'Negative'])
neutral_count = len(df[df['sentiment'] == 'Neutral'])

pos_ratio = positive_count / total_posts if total_posts > 0 else 0
neg_ratio = negative_count / total_posts if total_posts > 0 else 0
neu_ratio = neutral_count / total_posts if total_posts > 0 else 0

col1, col2, col3, col4 = st.columns(4)
with col1:
    st.metric("Total Mentions", f"{total_posts}")
with col2:
    st.metric("Positive Sentiment", f"{pos_ratio:.1%}", delta=f"{positive_count} posts")
with col3:
    st.metric("Negative Sentiment", f"{neg_ratio:.1%}", delta=f"-{negative_count} posts", delta_color="inverse")
with col4:
    st.metric("Neutral Sentiment", f"{neu_ratio:.1%}", delta=f"{neutral_count} posts", delta_color="off")

st.write("---")

layout_col1, layout_col2 = st.columns([1, 2])

with layout_col1:
    st.subheader("Sentiment Distribution")
    
    # Pie chart for sentiment distribution
    fig = px.pie(
        values=[positive_count, negative_count, neutral_count],
        names=["Positive", "Negative", "Neutral"],
        color=["Positive", "Negative", "Neutral"],
        color_discrete_map={
            "Positive": "#10B981",
            "Negative": "#EF4444",
            "Neutral": "#F59E0B"
        },
        hole=0.4
    )
    fig.update_layout(
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font_color='#F8FAF8',
        margin=dict(t=10, b=10, l=10, r=10),
        legend=dict(orientation="h", yanchor="bottom", y=-0.2, xanchor="center", x=0.5)
    )
    st.plotly_chart(fig, use_container_width=True)

    # Source Distribution
    st.subheader("Source Breakdown")
    source_counts = df['source'].value_counts()
    fig2 = px.bar(
        x=source_counts.index,
        y=source_counts.values,
        labels={'x': 'Data Source', 'y': 'Post Count'},
        color=source_counts.index,
        color_discrete_sequence=px.colors.qualitative.Plotly
    )
    fig2.update_layout(
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font_color='#F8FAF8',
        showlegend=False,
        margin=dict(t=10, b=10, l=10, r=10)
    )
    st.plotly_chart(fig2, use_container_width=True)

with layout_col2:
    st.subheader("Real-Time Sentiment Feed")
    
    for idx, row in df.iterrows():
        sentiment_class = "post-card-neutral"
        if row['sentiment'] == 'Positive':
            sentiment_class = "post-card-positive"
        elif row['sentiment'] == 'Negative':
            sentiment_class = "post-card-negative"
            
        published_str = row['published_at'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(row['published_at'], datetime) else str(row['published_at'])
        
        # Display each post inside a clean custom card
        st.markdown(f"""
            <div class="post-card {sentiment_class}">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;">
                    <span class="source-badge">{row['source'].upper()}</span>
                    <span style="font-size: 12px; color: #94A3B8;">{published_str}</span>
                </div>
                <h4 style="margin-top: 0; color: #F1F5F9;">{row['title'] if row['title'] else 'No Title'}</h4>
                <p style="color: #CBD5E1; font-size: 14px; line-height: 1.5;">{row['content']}</p>
                <div style="display: flex; gap: 8px; margin-top: 10px;">
                    <span style="background-color: #334155; font-size: 11px; padding: 2px 6px; border-radius: 4px; color: #94A3B8;">
                        Sentiment Confidence: {row['sentiment_score']:.2f}
                    </span>
                    {" ".join([f'<span style="background-color: #1E293B; border: 1px solid #475569; font-size: 11px; padding: 2px 6px; border-radius: 4px; color: #38BDF8;">#{kw}</span>' for kw in row['keywords']]) if isinstance(row['keywords'], list) else ''}
                </div>
            </div>
        """, unsafe_allow_html=True)
