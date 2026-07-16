"""
Historical Trends Dashboard Page
=================================

Visualizes historical sentiment trends over time using daily aggregated summaries.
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
st.set_page_config(page_title="Historical Trends - Tesla Sentiment Monitor", page_icon="📈", layout="wide")

# Styling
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
    </style>
""", unsafe_allow_html=True)

engine = get_engine()

# Mock fallback generator
def generate_mock_daily_summary():
    dates = [datetime.now().date() - timedelta(days=i) for i in range(14)]
    dates.reverse()
    
    mock_records = []
    # Create realistic varying metrics
    base_pos = [320, 340, 310, 290, 420, 480, 520, 450, 410, 390, 350, 490, 510, 530]
    base_neg = [110, 120, 140, 280, 180, 130, 90, 100, 150, 180, 240, 130, 110, 95]
    base_neu = [80, 95, 90, 110, 85, 90, 100, 110, 95, 80, 110, 100, 90, 85]
    
    for idx, d in enumerate(dates):
        tot = base_pos[idx] + base_neg[idx] + base_neu[idx]
        score = (base_pos[idx] - base_neg[idx]) / tot
        mock_records.append({
            "date": d,
            "brand": "Tesla",
            "source": "newsapi",
            "total_posts": tot,
            "positive_posts": base_pos[idx],
            "neutral_posts": base_neu[idx],
            "negative_posts": base_neg[idx],
            "average_sentiment_score": round(score, 4)
        })
        
    return pd.DataFrame(mock_records)

def load_daily_summary():
    if engine is None:
        return generate_mock_daily_summary(), True
    try:
        query = "SELECT * FROM daily_summary ORDER BY date ASC"
        df = pd.read_sql(query, con=engine)
        if df.empty:
            return generate_mock_daily_summary(), True
        return df, False
    except Exception as e:
        return generate_mock_daily_summary(), True

df, is_mock = load_daily_summary()

st.title("📈 Historical Sentiment Trends")
st.markdown("Visualizes long-term brand perception trends, moving averages, and sentiment distributions.")

if is_mock:
    st.info("💡 Showing demonstration fallback data. Run the Spark Batch job to populate historical statistics.")

# Date slider filter
min_date = df['date'].min()
max_date = df['date'].max()

if min_date == max_date:
    min_date = min_date - timedelta(days=1)

date_range = st.slider(
    "Select Date Range",
    min_value=min_date,
    max_value=max_date,
    value=(min_date, max_date)
)

filtered_df = df[(df['date'] >= date_range[0]) & (df['date'] <= date_range[1])]

# Metrics summary for date range
total_posts = filtered_df['total_posts'].sum()
pos_total = filtered_df['positive_posts'].sum()
neg_total = filtered_df['negative_posts'].sum()
neu_total = filtered_df['neutral_posts'].sum()

pos_ratio = pos_total / total_posts if total_posts > 0 else 0
neg_ratio = neg_total / total_posts if total_posts > 0 else 0

st.write("### Range Summary Statistics")
col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Total Mentions in Range", f"{total_posts:,}")
with col2:
    st.metric("Average Positive Ratio", f"{pos_ratio:.1%}")
with col3:
    st.metric("Average Negative Ratio", f"{neg_ratio:.1%}", delta_color="inverse")

st.write("---")

# Chart 1: Sentiment Trends Over Time
st.subheader("Daily Sentiment Class Volumes")
melted_df = filtered_df.melt(
    id_vars=['date'], 
    value_vars=['positive_posts', 'negative_posts', 'neutral_posts'],
    var_name='Sentiment', 
    value_name='Count'
)
melted_df['Sentiment'] = melted_df['Sentiment'].map({
    'positive_posts': 'Positive',
    'negative_posts': 'Negative',
    'neutral_posts': 'Neutral'
})

fig = px.line(
    melted_df,
    x='date',
    y='Count',
    color='Sentiment',
    color_discrete_map={
        "Positive": "#10B981",
        "Negative": "#EF4444",
        "Neutral": "#F59E0B"
    },
    markers=True
)
fig.update_layout(
    paper_bgcolor='rgba(0,0,0,0)',
    plot_bgcolor='rgba(0,0,0,0)',
    font_color='#F8FAF8',
    xaxis=dict(showgrid=True, gridcolor='#334155'),
    yaxis=dict(showgrid=True, gridcolor='#334155'),
    margin=dict(t=20, b=20, l=10, r=10)
)
st.plotly_chart(fig, use_container_width=True)

# Chart 2: Average Net Sentiment Score Trend
st.subheader("Net Sentiment Score Index")
st.markdown("*Net Sentiment Score measures overall brand positivity (-1.0 to 1.0)*")
fig2 = px.area(
    filtered_df,
    x='date',
    y='average_sentiment_score',
    labels={'average_sentiment_score': 'Net Sentiment Score'},
    line_shape='spline'
)
fig2.update_traces(
    line_color='#38BDF8',
    fillcolor='rgba(56, 189, 248, 0.2)'
)
fig2.update_layout(
    paper_bgcolor='rgba(0,0,0,0)',
    plot_bgcolor='rgba(0,0,0,0)',
    font_color='#F8FAF8',
    xaxis=dict(showgrid=True, gridcolor='#334155'),
    yaxis=dict(showgrid=True, gridcolor='#334155'),
    margin=dict(t=20, b=20, l=10, r=10)
)
st.plotly_chart(fig2, use_container_width=True)
