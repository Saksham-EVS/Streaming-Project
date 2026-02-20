import streamlit as st
from google.cloud import pubsub_v1
import json
import tempfile
import os
import subprocess
import pandas as pd
from googleapiclient.discovery import build
from google.oauth2.service_account import Credentials
from google.api_core.exceptions import NotFound
from google.cloud.devtools import cloudbuild_v1

st.title("⚙️ Cloud Run Job Orchestrator — Synthetic Data Generator")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()

creds = st.session_state["gcp_creds"]
project_id = creds.project_id
st.success(f"Authenticated with Project: **{project_id}**")


# -----------------------------------------------------------
# Helper: Run gcloud commands
# -----------------------------------------------------------
def run_cmd(cmd):
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result.stdout, result.stderr, result.returncode

# -----------------------------------------------------------
# 1️⃣ List Cloud Run Jobs
# -----------------------------------------------------------
st.subheader("📋 Existing Cloud Run Jobs")

region = st.selectbox(
    "Select Region",
    ["us-central1", "asia-south1", "asia-east1", "europe-west1"],
    key="region"
)

list_cmd = [
    st.session_state["gcloud_path"], "run", "jobs", "list",
    "--project", project_id,
    "--region", region,
    "--format=json"
]

stdout, stderr, code = run_cmd(list_cmd)

existing_jobs = json.loads(stdout) if stdout.strip() else []

job_names = [job["metadata"]["name"] for job in existing_jobs]

if job_names:
    st.success("Jobs Found:")
    st.json(job_names)
else:
    st.info("No Jobs present in this region.")
    
# -----------------------------------------------------------
# 2️⃣ Choice: Use Existing or Create New
# -----------------------------------------------------------
create_new = st.toggle("Create a New Synthetic Data Job")

if not create_new:
    # -------------------------------------------------------
    # Start Existing Job
    # -------------------------------------------------------
    st.subheader("▶️ Start an Existing Job")


    if job_names:
        job_to_run = st.selectbox("Select Job", job_names)
        run_time = st.number_input("Run Duration (seconds)", 60, 600, 120)

        if st.button("🚀 Run Job"):
            st.info("Launching job run…")

            run_cmd([
                st.session_state["gcloud_path"], "run", "jobs", "update",
                job_to_run,
                "--region", region,
                "--project", project_id,
                "--task-timeout", str(run_time)
            ])
            
            stdout, stderr, code = run_cmd([
                st.session_state["gcloud_path"], "run", "jobs", "execute",
                job_to_run,
                "--region", region,
                "--project", project_id
            ])
            
            st.success("Job execution triggered!")
            st.code(stdout)
            
    else:
        st.info("No existing jobs available to run.")
        
else:
    # -------------------------------------------------------
    # 3️⃣ Create a New Job
    # -------------------------------------------------------
    st.subheader("🆕 Create New Cloud Run Job")

    job_name = st.text_input("Job Name", "synthetic-generator")

    topic_name = st.text_input("Pub/Sub Topic Name", "stream_topic")

    script = st.text_area("Paste your Synthetic Stream Script", height=350)
    
    run_time = st.number_input(
        "Run Duration (seconds)", 60, 600, 120,
        help="Job will run only for this duration"
    )

    if st.button("Create Job"):
        if not script.strip():
            st.error("Script cannot be empty.")
            st.stop()

        # ----------------------------------------------------------------
        # Create Pub/Sub Topic if Needed
        # ----------------------------------------------------------------
        publisher = pubsub_v1.PublisherClient(credentials=creds)
        topic_path = publisher.topic_path(project_id, topic_name)
        
        try:
            publisher.get_topic(request={"topic": topic_path})
        except NotFound:
            publisher.create_topic(request={"name": topic_path})

        # ----------------------------------------------------------------
        # Build temp folder for Docker
        # ----------------------------------------------------------------
        tmp_dir = tempfile.mkdtemp()

        with open(os.path.join(tmp_dir, "app.py"), "w") as f:
            f.write(f"""
import os
import time
import json
from google.cloud import pubsub_v1

publisher = pubsub_v1.PublisherClient()
PROJECT_ID = os.environ["PROJECT_ID"]
PUBSUB_TOPIC = os.environ["PUBSUB_TOPIC"]

# user script
{script}

topic_path = publisher.topic_path(PROJECT_ID, PUBSUB_TOPIC)

start_time = time.time()
duration = int(os.environ.get("RUN_DURATION", "60"))

for event in stream():
    publisher.publish(topic_path, json.dumps(event).encode("utf-8"))
    if time.time() - start_time > duration:
        break
""")
            
        with open(os.path.join(tmp_dir, "Dockerfile"), "w") as f:
            f.write("""
FROM python:3.10-slim
WORKDIR /app
COPY . .
RUN pip install google-cloud-pubsub faker
CMD ["python", "app.py"]
""")

        image_uri = f"gcr.io/{project_id}/{job_name}"
        
        
        # Docker build + push
        st.info("Building & pushing container image...")
        subprocess.run([
            st.session_state["gcloud_path"], "builds", "submit",
            "--project", project_id,
            "--tag", image_uri,
            tmp_dir
        ], check=True)

        # Create Cloud Run Job
        st.info("Creating Cloud Run Job…")
        
        subprocess.run([
            st.session_state["gcloud_path"], "run", "jobs", "create", job_name,
            "--image", image_uri,
            "--region", region,
            "--project", project_id,
            "--set-env-vars",
            f"PROJECT_ID={project_id},PUBSUB_TOPIC={topic_name},RUN_DURATION={run_time}",
            "--tasks=1",
            "--max-retries=0",
            "--task-timeout", str(run_time)
        ], check=True)

        st.success("Job created successfully!")

# -----------------------------------------------------------
# 4️⃣ Delete Job
# -----------------------------------------------------------
st.markdown("---")
st.subheader("🗑 Delete Cloud Run Job")

job_to_delete = st.selectbox("Delete Job", [""] + job_names)

if st.button("❌ Delete Job"):
    if job_to_delete:
        subprocess.run([
            st.session_state["gcloud_path"], "run", "jobs", "delete",
            job_to_delete,
            "--region", region,
            "--project", project_id,
            "--quiet"
        ])
        st.success(f"Job '{job_to_delete}' deleted.")
    else:
        st.warning("Please select a job to delete.")
        
