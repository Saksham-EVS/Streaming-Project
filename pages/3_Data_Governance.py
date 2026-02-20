import streamlit as st

st.title("🧬 Data Governance Settings")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()

cdc = st.checkbox("Enable CDC")
scd = st.selectbox("Enable SCD Type", ["None", "Type 1", "Type 2"])
auto_schema = st.checkbox("Enable Auto Schema Evolution")
late_arrivals = st.selectbox("Late Arrival Handling", ["Reject", "Allow"])

st.session_state.data_governance = {
    "cdc": cdc,
    "scd": scd,
    "auto_schema": auto_schema,
    "late_arrivals": late_arrivals
}

st.success("Data governance settings saved.")
