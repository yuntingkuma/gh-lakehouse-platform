-- Row counts per layer, from the source files to gold (prod). Run before and after a
-- backfill or a cleared rerun: an idempotent rerun must leave every number unchanged.
SELECT
  (SELECT count(*) FROM read_files('/Volumes/workspace/bronze/gharchive_manifest/',
     format => 'json', schema => 'file STRING'))                  AS manifests,
  (SELECT count(DISTINCT _ingest_source_file) FROM workspace.bronze.events) AS bronze_files,
  (SELECT count(*) FROM workspace.bronze.events)                  AS bronze_rows,
  (SELECT count(*) FROM workspace.silver.events)                  AS silver_rows,
  (SELECT count(*) FROM workspace.gold.fct_events)                AS fct_events,
  (SELECT count(*) FROM workspace.gold.fct_repo_daily_activity)   AS daily_activity,
  (SELECT count(*) FROM workspace.gold.dim_repo)                  AS dim_repo,
  (SELECT count(*) FROM workspace.gold.dim_actor)                 AS dim_actor,
  (SELECT count(*) FROM workspace.snapshots.snap_repo)            AS snap_repo;
