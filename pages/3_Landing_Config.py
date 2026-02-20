import streamlit as st
# from gcp.bigquery import create_dataset

st.title("📥 Landing Zone Configuration")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()

project = st.session_state.get("selected_project")
dataset = st.text_input("BigQuery Bronze Dataset", "bronze")

# if st.button("Create BigQuery Dataset"):
    # ds_id = create_dataset(project, dataset)
    # st.success(f"Created dataset: {ds_id}")
