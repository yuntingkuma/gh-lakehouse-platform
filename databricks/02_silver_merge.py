# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: one row per GH Archive event
# MAGIC Streams new versions of `events` in the bronze schema and merges them into
# MAGIC `events` in the silver schema: typed columns, one row per
# MAGIC `(event_id, event_date)`.
# MAGIC Re-running, a replayed batch, or a full re-read of bronze adds no duplicates.

# COMMAND ----------

dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("silver_schema", "silver")
BRONZE = f"workspace.{dbutils.widgets.get('bronze_schema')}"
SILVER = f"workspace.{dbutils.widgets.get('silver_schema')}"

SOURCE = f"{BRONZE}.events"
TARGET = f"{SILVER}.events"
# apart from bronze's state, so silver can be reset without bronze re-reading the files
STATE = f"/Volumes/{SILVER.replace('.', '/')}/stream_state/events"
CHECKPOINT = f"{STATE}/checkpoint"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {SILVER}.stream_state "
    "COMMENT 'Structured Streaming checkpoints for silver'"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TARGET} (
        event_id             STRING,
        event_type           STRING,
        created_at           TIMESTAMP,
        event_date           DATE,
        actor_id             BIGINT,
        actor_login          STRING,
        repo_id              BIGINT,
        repo_name            STRING,
        org_login            STRING,
        payload              VARIANT,
        _ingest_source_file  STRING,
        _silver_loaded_at    TIMESTAMP
    )
    CLUSTER BY (event_date)
""")
# no ADD COLUMN IF NOT EXISTS in Databricks
if "_silver_loaded_at" not in spark.table(TARGET).columns:
    spark.sql(f"ALTER TABLE {TARGET} ADD COLUMN _silver_loaded_at TIMESTAMP")


# COMMAND ----------


def upsert_to_silver(batch_df, batch_id):
    """Type, deduplicate and insert one micro-batch; safe to replay."""
    if batch_df.isEmpty():
        return

    session = batch_df.sparkSession
    batch_df.createOrReplaceTempView("bronze_batch")

    # event_date from the UTC string: date(created_at) depends on the session time zone.
    # An event is (id, event_date): GH Archive reuses ids on other days (ADR 0005).
    # QUALIFY drops duplicates within the batch (the raw files contain some); the MERGE
    # handles duplicates across batches. current_timestamp() is evaluated once per
    # query, so a batch shares one _silver_loaded_at, which dbt uses as its watermark.
    session.sql("""
        SELECT
            id                                  AS event_id,
            type                                AS event_type,
            to_timestamp(created_at)            AS created_at,
            to_date(substr(created_at, 1, 10))  AS event_date,
            actor.id                            AS actor_id,
            actor.login                         AS actor_login,
            repo.id                             AS repo_id,
            repo.name                           AS repo_name,
            org.login                           AS org_login,
            payload,
            _ingest_source_file,
            current_timestamp()                 AS _silver_loaded_at
        FROM bronze_batch
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY id, to_date(substr(created_at, 1, 10))
            ORDER BY _ingest_loaded_at DESC
        ) = 1
    """).createOrReplaceTempView("updates")

    # insert-only: events never change. (event_id, event_date) is the key (ADR 0005);
    # event_date also prunes other dates (ADR 0002)
    session.sql(f"""
        MERGE INTO {TARGET} AS t
        USING updates AS s
        ON t.event_id = s.event_id AND t.event_date = s.event_date
        WHEN NOT MATCHED THEN INSERT *
    """)


# COMMAND ----------

# no mergeSchema: silver's schema only changes with an explicit ALTER TABLE
(
    spark.readStream.table(SOURCE)
    .writeStream.foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)
