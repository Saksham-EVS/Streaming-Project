# import streamlit as st
# from google_auth_oauthlib.flow import Flow

# CLIENT_SECRET_FILE = "client_secret.json"
# SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]

# def init_auth_flow():
#     return Flow.from_client_secrets_file(
#         CLIENT_SECRET_FILE,
#         scopes=SCOPES,
#         redirect_uri="http://localhost:8501"
#     )

# def start_oauth():
#     flow = init_auth_flow()
#     auth_url, _ = flow.authorization_url(prompt="consent")
#     st.session_state["auth_flow"] = flow
#     return auth_url

# def complete_oauth(auth_response_url):
#     flow = st.session_state["auth_flow"]
#     flow.fetch_token(authorization_response=auth_response_url)
#     st.session_state["creds"] = flow.credentials