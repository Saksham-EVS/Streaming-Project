import streamlit as st

st.title("🏗️ Medallion Architecture Designer")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()
    
bronze = st.text_input("Bronze Table")
silver = st.text_input("Silver Table")
gold = st.text_input("Gold Table")

if st.button("Save DAG"):
    st.session_state.dag = {
        "bronze": bronze,
        "silver": silver,
        "gold": gold
    }
    st.success("DAG Saved")
