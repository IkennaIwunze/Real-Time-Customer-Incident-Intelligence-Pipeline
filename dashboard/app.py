"""
Real-Time Customer Incident Intelligence Dashboard

This Streamlit app displays ticket insights from Redis cache.
"""

import streamlit as st
import redis
import os

# Redis connection from environment variables
redis_client = redis.Redis(
    host=os.environ.get("REDIS_HOST"),
    port=int(os.environ.get("REDIS_PORT")),
    decode_responses=True
)

try:
    redis_client.ping()
    redis_connected = True
except Exception as e:
    redis_connected = False
    redis_error = str(e)

# Page config
st.set_page_config(
    page_title="Incident Intelligence Dashboard",
    page_icon="🎫",
    layout="wide"
)

st.title("🎫 Real-Time Customer Incident Intelligence")

# Connection status
if redis_connected:
    st.success("✅ Connected to Redis")
else:
    st.error(f"❌ Failed to connect to Redis: {redis_error}")
    st.stop()

# Placeholder metrics
col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric("Total Tickets", "0", help="Total tickets in the system")

with col2:
    st.metric("Open Tickets", "0", help="Currently open tickets")

with col3:
    st.metric("Avg Resolution Time", "0.0h", help="Average time to resolve tickets")

with col4:
    st.metric("Critical Tickets", "0", help="High-priority unresolved tickets")

st.divider()

# Tabs
tab1, tab2, tab3 = st.tabs(["📊 Overview", "🔥 Priority Queue", "📈 Analytics"])

with tab1:
    st.subheader("Recent Tickets")
    st.info("Ticket data will appear here once the ingestion pipeline is running.")

with tab2:
    st.subheader("High-Priority Unresolved Tickets")
    st.info("Priority queue will be populated from Redis cache.")

with tab3:
    st.subheader("Ticket Analytics")
    st.info("Charts and analytics will be rendered here.")

st.divider()
st.caption("Data refreshes in real-time from Redis cache")
