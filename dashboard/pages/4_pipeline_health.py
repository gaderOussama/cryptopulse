"""
Page 4: Pipeline Health

Embeds Grafana dashboards for pipeline monitoring.
Falls back to link if embedding is not configured.
"""

import os

import streamlit as st
import streamlit.components.v1 as components

st.set_page_config(page_title="Pipeline Health - CryptoPulse", layout="wide")
st.title("Pipeline Health")

GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3001")

st.markdown("""
This page displays pipeline health metrics from Grafana.
Monitoring includes:
- Airflow task success/failure rates
- Kafka consumer lag
- Data freshness per source
- Error log stream
""")

# Try to embed Grafana
st.subheader("Grafana Dashboard")
try:
    grafana_embed_url = f"{GRAFANA_URL}/d/pipeline-health/pipeline-health?orgId=1&kiosk"
    components.iframe(grafana_embed_url, height=800, scrolling=True)
except Exception:
    st.info(
        f"Grafana dashboard is available at: {GRAFANA_URL}\n\n"
        "To enable embedding, set `GF_SECURITY_ALLOW_EMBEDDING=true` "
        "and `GF_AUTH_ANONYMOUS_ENABLED=true` in Grafana configuration."
    )

# Manual health check links
st.divider()
st.subheader("Service URLs")

col1, col2, col3, col4 = st.columns(4)
with col1:
    st.markdown(f"**Airflow**: [localhost:8080](http://localhost:8080)")
with col2:
    st.markdown(f"**Grafana**: [{GRAFANA_URL}]({GRAFANA_URL})")
with col3:
    st.markdown("**MinIO**: [localhost:9001](http://localhost:9001)")
with col4:
    st.markdown("**API Docs**: [localhost:8000/docs](http://localhost:8000/docs)")
