import argparse
import json
import logging
import datetime
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

# ------------------------------------------------------------
#                    CONFIG LOADER
# ------------------------------------------------------------

def load_config(path):
    with open(path, "r") as f:
        return json.load(f)


# ------------------------------------------------------------
#               TRANSFORM: PARSE EVENTS
# ------------------------------------------------------------

class ParseCDCEvent(beam.DoFn):
    def process(self, msg):
        """Parse Pub/Sub message into JSON."""
        try:
            record = json.loads(msg.decode("utf-8"))
            record["processing_ts"] = datetime.datetime.utcnow().isoformat() + "Z"
            yield record
        except Exception as e:
            logging.error(f"Failed to parse message: {e}")
            return


# ------------------------------------------------------------
#      TRANSFORM: ROUTE EVENTS BASED ON ENTITY TYPE
# ------------------------------------------------------------

class RouteByEntity(beam.DoFn):
    def process(self, record):
        entity = record.get("entity", "unknown")
        yield entity, record


# ------------------------------------------------------------
#  TRANSFORM: PREPARE FOR BIGQUERY WITH SCHEMA EVOLUTION
# ------------------------------------------------------------

class PrepareBQRecord(beam.DoFn):
    def __init__(self, schema_cfg):
        self.schema_cfg = schema_cfg

    def process(self, record):
        # BigQuery can accept flexible/nullable JSON structures.
        # Ensure PK exists; drop nothing else.
        for pk in self.schema_cfg["primary_keys"]:
            if pk not in record or record[pk] is None:
                return  # invalid record

        yield record


# ------------------------------------------------------------
#         TRANSFORM: WRITE GCS JSON FILES (RAW BRONZE)
# ------------------------------------------------------------

class WriteJSONToGCS(beam.DoFn):
    def __init__(self, cfg):
        self.cfg = cfg

    def process(self, kv):
        entity, record = kv
        now = datetime.datetime.utcnow()
        date = now.strftime("%Y-%m-%d")
        hour = now.strftime("%H")

        gcs_path = self.cfg["path"].format(entity=entity, date=date, hour=hour)
        filename = f"record-{now.timestamp()}.json"

        yield beam.io.fileio.WriteToFiles.FileResult(
            path=gcs_path + filename,
            contents=json.dumps(record)
        )


# ------------------------------------------------------------
#          PIPELINE BUILDING BLOCKS
# ------------------------------------------------------------

def run_pipeline(config):

    options = PipelineOptions(
        streaming=True,
        project=config["project_id"],
        region=config["region"],
        job_name=config["job_name"],
        runner=config["runner"],
        save_main_session=True,
    )

    p = beam.Pipeline(options=options)

    # Pub/Sub Source
    msgs = (
        p
        | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
            subscription=config["pubsub"]["subscription"]
        )
    )

    # Decode + parse
    parsed = msgs | "ParseCDCEvent" >> beam.ParDo(ParseCDCEvent())

    # Windowing Strategy
    window_cfg = config["windowing"]
    if window_cfg["type"] == "fixed":
        windowed = parsed | "FixedWindow" >> beam.WindowInto(
            beam.window.FixedWindows(window_cfg["duration_sec"]),
            allowed_lateness=datetime.timedelta(seconds=window_cfg["allowed_lateness_sec"]),
            accumulation_mode=beam.transforms.trigger.AccumulationMode.DISCARDING
        )
    else:
        windowed = parsed  # extend with session/sliding if you want

    # Route data by entity
    routed = windowed | "RouteByEntity" >> beam.ParDo(RouteByEntity())

    # --- WRITE TO GCS RAW ----
    if config["gcs"]["enabled"]:
        _ = (
            routed
            | "PrepForGCS" >> beam.Map(lambda x: x)  # passthrough
            | "WriteToGCS" >> beam.io.WriteToFiles(
                path=config["gcs"]["bucket"] + "/" + config["gcs"]["path"],
                shards=1,
                file_naming=beam.io.fileio.default_file_naming(".json")
            )
        )

    # --- WRITE TO BIGQUERY RAW ----
    if config["bigquery"]["enabled"]:
        bq_ready = routed | "PrepForBQ" >> beam.ParDo(PrepareBQRecord(config["schema"]))

        def to_bq_table(kv):
            entity, record = kv
            table_name = config["bigquery"]["table"].format(entity=entity)
            return {
                "table": f"{config['project_id']}:{config['bigquery']['dataset']}.{table_name}",
                "record": record,
            }

        bq_mapped = bq_ready | "BQMap" >> beam.Map(to_bq_table)

        _ = (
            bq_mapped
            | "WriteToBQ" >> beam.io.WriteToBigQuery(
                table=lambda x: x["table"],
                schema="SCHEMA_AUTODETECT",
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                custom_gcs_temp_location=f"gs://{config['gcs']['bucket']}/tmp"
            )
        )

    result = p.run()
    result.wait_until_finish()


# ------------------------------------------------------------
#                   ENTRYPOINT
# ------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to config.json")

    args, beam_args = parser.parse_known_args()

    cfg = load_config(args.config)
    run_pipeline(cfg)