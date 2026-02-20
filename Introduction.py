import streamlit as st
import json
import subprocess
import os
from google.oauth2 import service_account

st.set_page_config(page_title="GCP Streaming Platform", layout="wide")

st.title("⚡ SaaS Streaming Data Platform")
st.caption("Hybrid UI + GCP Automation with Streamlit")

st.write("""
This platform enables fully-automated streaming data ingestion,
Dataflow pipelines, Pub/Sub orchestration, Medallion Architecture,
and Observability — controlled through a Streamlit UI.
""")

      
# ------------------------------------------------------
# 1️⃣ Try direct "gcloud --version"
# ------------------------------------------------------
def check_gcloud_direct():
    try:
        result = subprocess.run(
            ["gcloud", "--version"],
            capture_output=True,
            text=True
        )
        return result.returncode == 0
    except FileNotFoundError:
        return False
    
# ------------------------------------------------------
# 2️⃣ Fallback: run "where gcloud" (Windows only)
# ------------------------------------------------------
def find_gcloud_paths():
    try:
        result = subprocess.run(
            ["where", "gcloud"],
            capture_output=True,
            text=True
        )
        output = result.stdout.strip().split("\n")
        return [p.strip() for p in output if os.path.exists(p.strip())]
    except Exception:
        return []
    
# ------------------------------------------------------
# Auto-detection flow
# ------------------------------------------------------
gcloud_ok = check_gcloud_direct()

if gcloud_ok:
    st.success("✅ gcloud detected globally via PATH")
    st.session_state["gcloud_path"] = "gcloud"  # use system PATH alias

else:
    st.warning("⚠️ gcloud not found in PATH. Searching for installed binaries...")

    paths = find_gcloud_paths()

    if not paths:
        st.error("❌ No gcloud executable found on this system.")
    else:
        st.info("Multiple gcloud installations detected:")
        choice = st.selectbox("Select the correct gcloud.exe", paths)

        if st.button("Use this gcloud path"):
            st.session_state["gcloud_path"] = choice
            st.success(f"Selected: `{choice}`")
     
               
# ------------------------------------------------------
# 3️⃣ Only show authentication once path is resolved
# ------------------------------------------------------
if "gcloud_path" in st.session_state:
    st.divider()
    st.subheader("🔑 Activate Service Account")

    key_file = st.file_uploader("Upload your Service Account JSON", type="json")

    if key_file and st.button("Activate SA in gcloud"):
        key_dict = json.load(key_file)
        
        try:
            creds = service_account.Credentials.from_service_account_info(key_dict)
            st.session_state["gcp_creds"] = creds
            st.session_state["project_id"] = creds.project_id
        except Exception as e:
            st.error(f"Invalid Service Account File: {e}")

        # Save key so gcloud can access it
        key_path = os.path.join(os.getcwd(), "sa_key.json")
        with open(key_path, "w") as f:
            json.dump(key_dict, f, indent=2)

        gcloud_cmd = st.session_state["gcloud_path"]

        try:
            result = subprocess.run(
                [gcloud_cmd, "auth", "activate-service-account", f"--key-file={key_path}"],
                capture_output=True,
                text=True
            )
            project_result= subprocess.run(
                [gcloud_cmd, "config", "set", "project", creds.project_id],
                capture_output=True,
                text=True
            )
            if result.returncode == 0 and project_result.returncode == 0:
                st.success("🎉 gcloud authenticated and project set successfully!")
                st.session_state["auth_done"] = True
            else:
                st.error(f"Authentication error: {result.stderr}")
                st.error(f"Project setting error: {project_result.stderr}")
        except Exception as e:
            st.error(str(e))   
            
            

# -------------------------------------------------------------------
# 4️⃣ STEP: Enable Required APIs
# -------------------------------------------------------------------
if "auth_done" in st.session_state and "apis_enabled" not in st.session_state:

    st.subheader("⚙️ Enable Required GCP APIs")

    required_apis = [
        "pubsub.googleapis.com",
        "run.googleapis.com",
        "cloudbuild.googleapis.com",
        "artifactregistry.googleapis.com",
        "iam.googleapis.com"
    ]

    if st.button("Enable APIs Now 🚀"):

        try:
            for api in required_apis:
                enable_cmd = [
                    st.session_state["gcloud_path"],
                    "services", "enable", api,
                    f"--project={st.session_state['project_id']}"
                ]
                subprocess.run(enable_cmd, check=True)

            st.session_state["apis_enabled"] = True
            st.success("All required APIs enabled successfully!")

        except Exception as e:
            st.error(f"API enabling failed: {e}")

# -------------------------------------------------------------------
# 5️⃣ STEP: Move to the rest of your platform
# -------------------------------------------------------------------
if "apis_enabled" in st.session_state:
    st.success("🎉 GCP Environment Fully Ready!")
    st.write("Navigate to the next module to deploy streaming services.")
