# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: GH Archive events with Auto Loader
# MAGIC Reads new `.json.gz` files from the raw volume and appends them to
# MAGIC `workspace.bronze.events`, keeping every field as delivered.
# MAGIC `payload` is stored as VARIANT; see `docs/adr/0001-bronze-payload.md`.

# COMMAND ----------

from pyspark.sql import functions as F

SOURCE = "/Volumes/workspace/bronze/gharchive_raw/"
# outside SOURCE, so Auto Loader never reads its own state as data
STATE = "/Volumes/workspace/bronze/autoloader_state/events"
CHECKPOINT = f"{STATE}/checkpoint"
SCHEMA_LOCATION = f"{STATE}/schema"
TARGET = "workspace.bronze.events"

# COMMAND ----------

spark.sql(
    "CREATE VOLUME IF NOT EXISTS workspace.bronze.autoloader_state "
    "COMMENT 'Auto Loader checkpoints and inferred schemas'"
)

# COMMAND ----------

df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    .option("cloudFiles.inferColumnTypes", "true")
    # new payload fields never stop the stream (ADR 0001)
    .option("cloudFiles.schemaHints", "payload VARIANT")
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
    # a new field outside payload stops the stream once; the retry adds it (ADR 0001)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET)
    .awaitTermination()
)
