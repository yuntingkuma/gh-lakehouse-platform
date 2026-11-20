# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: one row per GH Archive event
# MAGIC Streams new versions of `workspace.bronze.events` and merges them into
# MAGIC `workspace.silver.events`: typed columns, one row per `event_id`.
# MAGIC Re-running, a replayed batch, or a full re-read of bronze adds no duplicates.

# COMMAND ----------

SOURCE = "workspace.bronze.events"
TARGET = "workspace.silver.events"
# Silver's stream state lives under silver, apart from bronze's, so it can be
# reset on its own without making bronze re-read every raw file
STATE = "/Volumes/workspace/silver/stream_state/events"
CHECKPOINT = f"{STATE}/checkpoint"

# COMMAND ----------

# Idempotent: both do nothing if they already exist
spark.sql(
    "CREATE VOLUME IF NOT EXISTS workspace.silver.stream_state "
    "COMMENT 'Structured Streaming checkpoints for silver'"
)

# An explicit schema keeps silver strict: a new bronze column can't slip in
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
# Tables created before this column existed get it here. Databricks has no
# ADD COLUMN IF NOT EXISTS, so check first to keep the notebook re-runnable.
# Rows written before it keep NULL.
if "_silver_loaded_at" not in spark.table(TARGET).columns:
    spark.sql(f"ALTER TABLE {TARGET} ADD COLUMN _silver_loaded_at TIMESTAMP")


# COMMAND ----------


def upsert_to_silver(batch_df, batch_id):
    """Type, deduplicate and insert one micro-batch of bronze rows into silver.

    Safe to run more than once for the same batch: the MERGE only inserts
    event_ids that silver doesn't have yet.
    """
    # Skip empty micro-batches so the MERGE doesn't commit an empty version
    if batch_df.isEmpty():
        return

    # The function may not run where it was defined; use the batch's own session
    session = batch_df.sparkSession
    batch_df.createOrReplaceTempView("bronze_batch")

    # 1. Typed columns, listed one by one so a new bronze column never reaches silver.
    #    event_date comes from the UTC string itself: date(created_at) would use the
    #    session time zone, give a different date for the same event in a non-UTC
    #    session, and break the event_date condition in the MERGE below.
    # 2. Duplicates inside the batch (the raw files hold some byte-identical events);
    #    duplicates across batches are handled by the MERGE. Copies from the same file
    #    share one _ingest_loaded_at, so the ORDER BY is a tie today; that's fine
    #    while the copies are byte-identical, and picks the latest load otherwise.
    # 3. _silver_loaded_at is when the row reached silver; dbt reads only rows newer
    #    than what it already has. current_timestamp() is evaluated once per query,
    #    so a whole batch shares one value and lands in one commit.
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
        QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ingest_loaded_at DESC) = 1
    """).createOrReplaceTempView("updates")

    # 4. Insert-only: events never change, so an existing event_id is left alone.
    #    The event_date condition lets the MERGE skip dates not in this batch
    #    (ADR 0002); it's safe because an event's date comes from its own created_at.
    session.sql(f"""
        MERGE INTO {TARGET} AS t
        USING updates AS s
        ON t.event_id = s.event_id AND t.event_date = s.event_date
        WHEN NOT MATCHED THEN INSERT *
    """)


# COMMAND ----------

# No mergeSchema: silver's schema only changes on purpose (ALTER TABLE), and the
# writes happen in the MERGE above, not in writeStream
(
    spark.readStream.table(SOURCE)
    .writeStream.foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)
