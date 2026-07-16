"""
Alerting Dashboard Page
=======================

Monitors and displays system alerts for sudden spikes in negative sentiment
or high volumes of critical brand mentions.
"""

import os
import sys
import pandas as pd
import streamlit as st
from datetime import datetime, timedelta

# Add project root to sys.path to resolve imports
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from config.config import get_settings
from sql.database import get_engine

# Page Settings
st.set_page_config(page_title="System Alerts - Tesla Sentiment Monitor", page_icon="🚨", layout="wide")

# Styling
st.markdown("""
    <style>
        .main {
            background-color: #0F172A;
            color: #F8FAF8;
        }
        .alert-card {
            background-color: #1E293B;
            padding: 20px;
            border-radius: 10px;
            margin-bottom: 15px;
            border-left: 5px solid #EF4444;
        }
        .alert-severity-critical {
            border-left: 5px solid #EF4444;
        }
        .alert-severity-warning {
            border-left: 5px solid #F59E0B;
        }
        .alert-severity-info {
            border-left: 5px solid #38BDF8;
        }
        .severity-badge {
            background-color: #EF4444;
            color: white;
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 11px;
            font-weight: bold;
        }
        .severity-badge-warning {
            background-color: #F59E0B;
        }
        .severity-badge-info {
            background-color: #38BDF8;
        }
    </style>
""", unsafe_allow_html=True)

engine = get_engine()

# Mock fallback generator
def generate_mock_alerts():
    return pd.DataFrame([
        {
            "id": 1,
            "timestamp": datetime.now() - timedelta(minutes=15),
            "message": "Negative sentiment spike detected: 73% negative sentiment in the last hour regarding 'voluntary recall camera issue'.",
            "severity": "Critical"
        },
        {
            "id": 2,
            "timestamp": datetime.now() - timedelta(hours=2),
            "message": "Surge in brand mentions: Mentions volume is 340% higher than the rolling hourly baseline.",
            "severity": "Warning"
        },
        {
            "id": 3,
            "timestamp": datetime.now() - timedelta(hours=5),
            "message": "Negative commentary detected on Hacker News regarding autopilot hardware safety.",
            "severity": "Info"
        }
    ])

def load_alerts():
    if engine is None:
        return generate_mock_alerts(), True
    try:
        query = "SELECT * FROM alerts ORDER BY timestamp DESC LIMIT 50"
        df = pd.read_sql(query, con=engine)
        if df.empty:
            return generate_mock_alerts(), True
        return df, False
    except Exception as e:
        return generate_mock_alerts(), True

df, is_mock = load_alerts()

st.title("🚨 Live Sentiment Alerts")
st.markdown("Real-time monitoring for brand crises, anomaly detection, and negative sentiment spikes.")

if is_mock:
    st.info("💡 Showing demonstration fallback data. Stream thresholds and alert triggers will populate this section in real-time.")

# Display stats
col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Active Alerts", len(df))
with col2:
    st.metric("Critical Spikes", len(df[df['severity'] == 'Critical']))
with col3:
    st.metric("Warning Anomalies", len(df[df['severity'] == 'Warning']))

st.write("---")

# Render active alerts list
st.subheader("System Event Log")

for idx, row in df.iterrows():
    sev_class = "alert-severity-info"
    badge_class = "severity-badge-info"
    if row['severity'] == 'Critical':
        sev_class = "alert-severity-critical"
        badge_class = "severity-badge"
    elif row['severity'] == 'Warning':
        sev_class = "alert-severity-warning"
        badge_class = "severity-badge-warning"
        
    ts_str = row['timestamp'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(row['timestamp'], datetime) else str(row['timestamp'])
    
    st.markdown(f"""
        <div class="alert-card {sev_class}">
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;">
                <span class="{badge_class}" style="color: white; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: bold;">
                    {row['severity'].upper()}
                </span>
                <span style="font-size: 12px; color: #94A3B8;">{ts_str}</span>
            </div>
            <p style="color: #F1F5F9; font-size: 15px; margin: 0; line-height: 1.5;">{row['message']}</p>
        </div>
    """, unsafe_allow_html=True)
