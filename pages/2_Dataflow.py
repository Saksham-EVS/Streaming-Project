import streamlit as st
import json
from google.cloud import storage, dataflow_v1beta3

st.set_page_config(page_title="Dynamic Dataflow Launcher", layout="wide")

st.title("🔥 Config-Driven Dataflow Pipeline Launcher")

# Ensure Service Account is loaded
if "gcp_creds" not in st.session_state:
    st.error("Please upload your Service Account key first.")
    st.stop()

# ---------------------------------------------------------
# 1. Basic config inputs
# ---------------------------------------------------------
st.header("🔧 Pipeline Configuration")

project = st.text_input("GCP Project ID")
region = st.text_input("Region (e.g. us-central1)")
job_name = st.text_input("Job Name", value="cdc-pipeline")

subscription = st.text_input("Pub/Sub Subscription")

# Landing options
st.header("📦 Landing Zones")

landing_gcs = st.checkbox("Enable GCS Landing", value=True)
landing_bq = st.checkbox("Enable BigQuery Landing", value=True)

gcs_bucket = st.text_input("GCS Bucket", disabled=not landing_gcs)
gcs_path = st.text_input("GCS Path Format", value="bronze/raw/{entity}/dt={date}/hr={hour}/", disabled=not landing_gcs)

bq_dataset = st.text_input("BQ Dataset", disabled=not landing_bq)
bq_table = st.text_input("BQ Table Format", value="{entity}_raw", disabled=not landing_bq)

# ---------------------------------------------------------
# 2. Schema Builder
# ---------------------------------------------------------
st.header("🧬 Schema Builder (Dynamic)")

st.markdown("Add fields and types to generate schema.json dynamically:")

if "schema" not in st.session_state:
    st.session_state.schema = []

new_field = st.text_input("Field Name")
new_type = st.selectbox("Type", ["STRING", "INT64", "FLOAT64", "BOOL", "TIMESTAMP", "RECORD"])

if st.button("Add Field"):
    st.session_state.schema.append({"name": new_field, "type": new_type})

st.write("### Current Schema:")
st.json(st.session_state.schema)

# ---------------------------------------------------------
# 3. Windowing Config
# ---------------------------------------------------------
st.header("⏱️ Window & Lateness Handling")

win_type = st.selectbox("Window Type", ["fixed", "sliding"])
win_dur = st.number_input("Window Duration (seconds)", min_value=10, value=60)
lateness = st.number_input("Allowed Lateness (seconds)", min_value=0, value=300)

# ---------------------------------------------------------
# 4. Generate Config JSON
# ---------------------------------------------------------
config = {
    "project_id": project,
    "region": region,
    "job_name": job_name,
    "runner": "DataflowRunner",

    "pubsub": {"subscription": subscription},

    "gcs": {
        "enabled": landing_gcs,
        "bucket": gcs_bucket,
        "path": gcs_path
    },

    "bigquery": {
        "enabled": landing_bq,
        "dataset": bq_dataset,
        "table": bq_table,
        "schema_autodetect": True
    },

    "windowing": {
        "type": win_type,
        "duration_sec": win_dur,
        "allowed_lateness_sec": lateness
    },

    "schema": {
        "fields": st.session_state.schema,
        "primary_keys": ["pk"]   # optional dynamic later
    }
}

st.write("### Generated Config JSON")
st.json(config)

# ---------------------------------------------------------
# 5. Upload Config to GCS (optional)
# ---------------------------------------------------------
def upload_config_to_gcs(cfg, bucket, path="configs/config.json"):
    client = storage.Client()
    b = client.bucket(bucket)
    blob = b.blob(path)
    blob.upload_from_string(json.dumps(cfg), content_type="application/json")
    return f"gs://{bucket}/{path}"

# ---------------------------------------------------------
# 6. Launch Dataflow Job (Flex Template)
# ---------------------------------------------------------
def launch_dataflow(cfg_path):
    client = dataflow_v1beta3.TemplatesServiceClient()

    req = dataflow_v1beta3.LaunchFlexTemplateRequest(
        project_id=project,
        launch_parameters={
            "jobName": job_name,
            "parameters": {
                "config": cfg_path
            },
            "containerSpecGcsPath": "gs://my-templates/cdc-template.json"
        },
        location=region
    )
    return client.launch_flex_template(request=req)

# ---------------------------------------------------------
# 7. Launch Button
# ---------------------------------------------------------
if st.button("🚀 Launch Dataflow Pipeline"):
    if landing_gcs and not gcs_bucket:
        st.error("GCS bucket required.")
    else:
        config_uri = upload_config_to_gcs(config, gcs_bucket)
        response = launch_dataflow(config_uri)
        st.success("Dataflow Pipeline Launched Successfully!")
        st.json(response)
 