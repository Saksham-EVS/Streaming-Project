import streamlit as st
# from gcp.logs import get_logs

st.title("📊 Observability Dashboard")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()

project = st.session_state.get("selected_project")

# logs = get_logs(project, 'resource.type="cloud_run_revision"')

# st.write("### Cloud Run Logs")
# st.json(logs)
