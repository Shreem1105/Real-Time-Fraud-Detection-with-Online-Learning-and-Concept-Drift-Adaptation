import streamlit as st
import duckdb
import pandas as pd
import time
import plotly.express as px
import plotly.graph_objects as go

import os

# --- Config ---
st.set_page_config(
    page_title="Fraud Detection Dashboard",
    page_icon="🛡️",
    layout="wide",
)

DB_PATH = os.getenv("DB_PATH", "fraud.db")

# --- Database Connection ---
@st.cache_resource
def get_connection():
    """
    Connects to an in-memory DuckDB and attaches the production DB
    in READ_ONLY mode with retry logic to handle transient locks.
    """
    max_retries = 10
    retry_delay = 1.0
    
    for i in range(max_retries):
        try:
            # Wait for file to exist first (Engine must create it)
            if not os.path.exists(DB_PATH):
                time.sleep(retry_delay)
                continue
                
            con = duckdb.connect(":memory:")
            # Use ATTACH to open the file in read-only mode safely
            # we do not use WAL, so we expect a clean file
            con.execute(f"ATTACH '{DB_PATH}' AS prod (READ_ONLY)")
            con.execute("SET search_path = 'prod'")
            return con
        except Exception as e:
            time.sleep(retry_delay)
            if i == max_retries - 1:
                st.error(f"Failed to connect to DB after {max_retries} attempts: {e}")
                return None
    return None

def load_data(con):
    if not con:
        return pd.DataFrame()
    
    query = """
        SELECT 
            transaction_id,
            timestamp,
            amount,
            prediction,
            is_fraud,
            confidence,
            drift_detected,
            features
        FROM prod.predictions
        ORDER BY timestamp DESC
        LIMIT 1000
    """
    try:
        df = con.execute(query).df()
        return df
    except Exception as e:
        # Retry connection if query fails (e.g. lost attachment)
        st.cache_resource.clear()
        st.error(f"Error querying data: {e}")
        return pd.DataFrame()

# --- UI Layout ---
st.title("🛡️ Real-Time Fraud Detection Dashboard")

col1, col2 = st.columns([3, 1])

with col2:
    st.subheader("System Status")
    auto_refresh = st.toggle("Auto-Refresh (2s)", value=True)
    
    con = get_connection()
    if con:
        st.success("Connected to DuckDB (Read-Only)")
    else:
        st.error("Database Disconnected")

# --- Main Loop ---
placeholder = st.empty()

while True:
    df = load_data(con)
    
    with placeholder.container():
        if df.empty:
            st.warning("No data found in database yet. Waiting for system to start...")
        else:
            # Metrics Calculation
            total_txns = len(df)
            fraud_txns = df[df['prediction'] == 1].shape[0]
            drift_events = df[df['drift_detected'] == True].shape[0]
            
            # KPI Cards
            kpi1, kpi2, kpi3 = st.columns(3)
            kpi1.metric("Total Transactions (Last 1000)", total_txns)
            kpi2.metric("Fraud Detected", fraud_txns)
            kpi3.metric("Drift Alerts", drift_events, delta_color="inverse")
            
            # --- Visualizations ---
            st.divider()
            
            # 1. Timeline of Fraud Scores with Drift Alerts
            fig_score = go.Figure()
            
            # Fraud Score Line
            fig_score.add_trace(go.Scatter(
                x=df['timestamp'], 
                y=df['confidence'],
                mode='lines',
                name='Fraud Score',
                line=dict(color='#00CC96')
            ))
            
            # Drift Lines
            drift_times = df[df['drift_detected'] == True]['timestamp']
            for dt in drift_times:
                fig_score.add_vline(x=dt, line_width=2, line_dash="dash", line_color="red", annotation_text="Drift", annotation_position="top right")

            fig_score.update_layout(title="Fraud Scores & Drift Events (Recent)", xaxis_title="Time", yaxis_title="Fraud Score (0-1)", height=400)
            st.plotly_chart(fig_score, use_container_width=True)

            # 2. Accuracy Calculation (Rolling)
            # Assuming 'is_fraud' is Ground Truth (simulated immediately in this project) is available
            # Note: prediction matches is_fraud logic
            df['correct'] = (df['prediction'] == df['is_fraud']).astype(int)
            df['rolling_accuracy'] = df['correct'].expanding().mean()
            
            fig_acc = px.line(df, x='timestamp', y='rolling_accuracy', title='Model Accuracy Over Time')
            fig_acc.update_traces(line_color='#636EFA')
            fig_acc.update_yaxes(range=[0, 1.1])
            st.plotly_chart(fig_acc, use_container_width=True)

            # --- Data Table ---
            st.subheader("Recent Transactions")
            st.dataframe(
                df[['timestamp', 'transaction_id', 'amount', 'prediction', 'drift_detected']].head(20),
                use_container_width=True,
                hide_index=True
            )
            
    if not auto_refresh:
        break
    time.sleep(2)
