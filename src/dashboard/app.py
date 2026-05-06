import streamlit as st
import duckdb
import pandas as pd
import os

st.set_page_config(page_title="Streamforge Dashboard", layout="wide")

st.title("Streamforge Analytics Dashboard")
st.markdown("Bronze (Iceberg) → Silver (dbt) → Gold (dbt marts)")

# duckdb_path is configured in docker-compose.yml
duckdb_path = os.getenv("DUCKDB_PATH", "/app/data/duckdb/warehouse.duckdb")

try:
    # Use read_only=True to allow concurrent access with Airflow/dbt
    conn = duckdb.connect(duckdb_path, read_only=True)
except Exception as e:
    st.error(f"Could not connect to DuckDB database at {duckdb_path}: {e}")
    st.stop()

st.header("Daily Active Users (DAU)")
try:
    dau_df = conn.execute("SELECT * FROM main.daily_active_users").df()
    if not dau_df.empty:
        st.line_chart(data=dau_df, x="event_date", y="dau")
        
        st.subheader("DAU Data")
        st.dataframe(dau_df)
    else:
        st.info("No DAU data available yet.")
except Exception as e:
    st.warning(f"DAU table not available yet. Has the dbt pipeline run? ({e})")

st.header("Top Page Views")
try:
    pv_df = conn.execute("SELECT * FROM main.page_views_summary ORDER BY views DESC LIMIT 10").df()
    if not pv_df.empty:
        st.bar_chart(data=pv_df, x="url", y="views")
        
        st.subheader("Page Views Data")
        st.dataframe(pv_df)
    else:
        st.info("No page views data available yet.")
except Exception as e:
    st.warning(f"Page views table not available yet. Has the dbt pipeline run? ({e})")

conn.close()
