"""Streamlit entry point. Start from the repository root."""
from datetime import datetime, timezone
import streamlit as st

from data_access import BUSINESS, MONITORING, live_results, preview_results
import business_analytics
import pipeline_monitoring

st.set_page_config(page_title="Car Manufacturing Analytics", layout="wide", initial_sidebar_state="expanded")
st.markdown("""
<style>
[data-testid="stMetric"] {padding: 15px 17px; border: 1px solid rgba(128,128,128,.27); border-radius: 10px;}
[data-testid="stMetricValue"] {font-size: clamp(18px, 2vw, 30px);}
.block-container {max-width: 1500px; padding-top: 2.2rem;}
</style>
""", unsafe_allow_html=True)

with st.sidebar:
    st.header("Manufacturing analytics")
    mode = st.radio("Data source", ["Local preview", "Live Databricks"])
    page = st.radio("View", ["Business overview", "Pipeline monitoring"])
    preview = mode == "Local preview"
    replay = st.checkbox("Simulate Day 2 replay after Day 3", value=False) if preview else False
    refresh = st.button("Refresh data", use_container_width=True)
    st.caption("Read-only dashboard. The pipeline is executed separately.")

st.title(page)
if preview:
    st.info("Local preview: reconstructed from the supplied reference files. Attempt timestamps are simulated; this is not a deployed Spark or Databricks run.")
else:
    st.info("Live Databricks: queries read the Gold and control tables. Refresh after the pipeline finishes; queries are not one atomic snapshot.")

# Cache only in the current browser session; changing mode or refresh clears it.
mode_key = (mode, replay)
if refresh or st.session_state.get("dashboard_mode_key") != mode_key:
    st.session_state["dashboard_results"] = {}
    st.session_state["dashboard_mode_key"] = mode_key
cache = st.session_state.setdefault("dashboard_results", {})
names = BUSINESS if page == "Business overview" else MONITORING
if page not in cache:
    try:
        with st.spinner("Loading dashboard datasets…"):
            result = preview_results(names, replay=replay) if preview else live_results(names)
        cache[page] = (result, datetime.now(timezone.utc))
    except FileNotFoundError:
        st.error("Required project files were not found. Check the SQL query folder and data/day1, data/day2, data/day3.")
        st.stop()
    except Exception:
        # Avoid displaying credentials, connector exceptions or source data in UI.
        if preview:
            st.error("Local preview could not be built. Check the existing notebooks, reference data and dashboard dependencies. Run the dashboard tests for details.")
        else:
            st.error("Live query failed. Check dashboard/.env, warehouse availability, your permissions and whether Gold/control tables have been initialized. No local data is substituted.")
        st.stop()
data, fetched = cache[page]
st.caption("Fetched at " + fetched.strftime("%Y-%m-%d %H:%M:%S UTC"))
if page == "Business overview":
    business_analytics.render(data)
else:
    pipeline_monitoring.render(data, preview=preview)
