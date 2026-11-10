# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: GH Archive events with Auto Loader
# MAGIC Reads new `.json.gz` files from the raw volume and appends them to
# MAGIC `workspace.bronze.events`, keeping every field as delivered.
# MAGIC `payload` is stored as VARIANT; see `docs/adr/0001-bronze-payload.md`.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE = "/Volumes/workspace/bronze/gharchive_raw/"
# Checkpoint and schema live in their own volume, outside SOURCE, so Auto Loader
# never reads its own bookkeeping files as data
STATE = "/Volumes/workspace/bronze/autoloader_state/events"
CHECKPOINT = f"{STATE}/checkpoint"
SCHEMA_LOCATION = f"{STATE}/schema"
TARGET = "workspace.bronze.events"

# COMMAND ----------

# Idempotent: does nothing if the volume already exists
spark.sql(
    "CREATE VOLUME IF NOT EXISTS workspace.bronze.autoloader_state "
    "COMMENT 'Auto Loader checkpoints and inferred schemas'"
)

# COMMAND ----------

df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    # Without this every column is STRING, objects included (actor, repo, org)
    .option("cloudFiles.inferColumnTypes", "true")
    # payload's shape depends on the event type and changes without notice; as
    # VARIANT, new payload fields never stop the stream (ADR 0001)
    .option("cloudFiles.schemaHints", "payload VARIANT")
    # only GH Archive files; skips .DS_Store and anything else in the volume
    .option("pathGlobFilter", "*.json.gz")
    .load(SOURCE)
)

# COMMAND ----------

df_with_meta = df.select(
    "*",
    F.col("_metadata.file_path").alias("_ingest_source_file"),
    F.col("_metadata.file_modification_time").alias("_ingest_file_modified_at"),
    F.current_timestamp().alias("_ingest_loaded_at"),
)

# COMMAND ----------

(
    df_with_meta.writeStream.option("checkpointLocation", CHECKPOINT)
    # Auto Loader evolves its own schema, but the Delta table rejects a new column
    # (DELTA_METADATA_MISMATCH) unless the writer may merge it in. Needed when a new
    # field appears outside payload (top level, or inside actor / repo / org): the
    # stream stops once, and the restart adds the field to the table (ADR 0001).
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET)
    .awaitTermination()
)
