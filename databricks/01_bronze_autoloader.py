# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: GH Archive events with Auto Loader
# MAGIC Reads new `.json.gz` files from the raw volume and appends them to
# MAGIC `workspace.bronze.events`, keeping every field as delivered.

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
    .trigger(availableNow=True)
    .toTable(TARGET)
    .awaitTermination()
)
