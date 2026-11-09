# 1. How to store `payload` in bronze

Status: Accepted
Date: 2026-11-09

## Context

Every GH Archive event has the same top-level fields (`id`, `type`, `actor`, `repo`, `org`, `public`, `created_at`), but `payload` depends on the event type. A `PushEvent` payload has `ref`, `head` and `push_id`; a `PullRequestReviewCommentEvent` payload has a whole comment with a code diff, user details and links; a `WatchEvent` payload has just `action`. One hour of data holds 16 event types. When Spark infers a single schema for all of them, `payload` becomes one struct that merges every event type's fields, and its type description alone is 11,576 characters long. GitHub can also add fields to a payload at any time without notice.

The bronze layer has two rules: keep every field that arrives, and don't stop because the upstream format changed. Bronze is loaded with Auto Loader on serverless compute, using `trigger(availableNow=True)`, and will be run by a scheduled job.

Auto Loader's defaults matter here. With no options, it infers every top-level JSON column as STRING, including the objects `actor`, `org`, `payload` and `repo`, which are stored as raw JSON text. Structs and typed values only appear with `cloudFiles.inferColumnTypes = true`.

The options were tested in a lab before deciding: 100 real events from 2026-10-01 05:00 were loaded first, then one fake event whose `payload` had an extra field (`my_new_field = "hello"`) was added and the stream was run again. Each option used its own table, checkpoint and schema location.

## Options

All three options below use `cloudFiles.inferColumnTypes = true`, so `actor`, `repo` and `org` are structs and only `payload` differs.

**A. Let Auto Loader infer `payload` as a struct**

- The new field stopped the stream with `UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH`. Auto Loader added the field to its own schema before stopping, and the message said it "can be fixed by an automatic retry".
- Restarting still failed, with `DELTA_METADATA_MISMATCH`: Auto Loader's schema had the new field but the Delta table's schema didn't. The run only succeeded after adding `.option("mergeSchema", "true")` to the writer. The session setting `spark.databricks.delta.schema.autoMerge.enabled` is not allowed on serverless ("Table ACLs are enabled ... automatic schema migration is not allowed").
- After that, `payload.my_new_field` was a typed field and returned `hello`.
- Pros: plain `payload.field` queries, types inferred for every field.
- Cons: every new payload field stops the stream once and needs a restart; the struct is huge and mostly NULL, since each row only uses its own event type's fields.

**B. Store `payload` as STRING** (`cloudFiles.schemaHints = "payload STRING"`)

- The new field did not stop the stream. It stayed inside the raw JSON text, so the schema never changed.
- `payload:my_new_field` and `get_json_object(payload, '$.my_new_field')` both returned `hello`. `payload.my_new_field` does not work on a string (`INVALID_EXTRACT_BASE_FIELD_TYPE`).
- Pros: never stops on payload changes, nothing is lost.
- Cons: every query re-parses the whole string to read one field, and a single payload can hold a code diff and a dozen URLs; every value comes out as a string.

**C. Store `payload` as VARIANT** (`cloudFiles.schemaHints = "payload VARIANT"`)

- The new field did not stop the stream. A variant holds any shape, so the column's type didn't change.
- `payload:my_new_field::STRING` returned `hello`. `_rescued_data` stayed empty in B and C as well as A.
- Pros: never stops on payload changes, nothing is lost, and the payload is parsed once on write into a binary format, so reads don't re-parse text.
- Cons: values need an explicit cast (`::STRING`, `::BIGINT`); variant paths are case-sensitive; a JSON null inside a variant is not a SQL NULL (`IS NULL` is false, use `is_variant_null`); variant columns can't be grouped, ordered or used as cluster keys without casting.

**Also considered, not tested**

- `cloudFiles.schemaEvolutionMode = rescue`: the stream never stops; a field missing from the schema goes into `_rescued_data` as JSON instead. It would also avoid the restarts described under Consequences. Rejected because new fields would never become real columns: they would stay in `_rescued_data` until someone changed the schema by hand, and `_rescued_data` would no longer work as a signal that the upstream format changed, since it would fill up with every new field.
- `singleVariantColumn`: the whole record goes into one VARIANT column, so the stream never stops for any new field. Rejected because even `id`, `type` and `created_at` would need a cast on every read, the target table must already exist with a single VARIANT column, and the rescued data column is not supported in this mode.

## Decision

We will store `payload` as VARIANT in `workspace.bronze.events`, with `cloudFiles.inferColumnTypes = true` and `cloudFiles.schemaHints = "payload VARIANT"`, which is option C exactly as tested. C is the only option that keeps every field and never stops on payload changes without re-parsing text on every read. The writer will set `.option("mergeSchema", "true")` so that new fields outside `payload` can reach the Delta table after Auto Loader evolves its schema.

## Consequences

- New fields inside `payload` never stop the bronze stream and are never dropped. This is the most common upstream change, since each event type's payload evolves on its own.
- New fields **outside** `payload` still stop the stream once, as in option A. That covers new top-level fields and new fields inside the `actor`, `repo` and `org` structs. Tested with the same settings as this decision: a fake event with `actor.my_new_actor_field = "hello"` stopped the stream with `UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH`, and the next run, with `mergeSchema` on the writer, added the field to the `actor` struct and loaded the event.
- When the stream stops inside a job, the job task fails ("Some streams terminated before this command could finish!"), even if the code catches the exception. The bronze job needs automatic retries so that the restart happens without someone stepping in.
- `actor`, `repo` and `org` are typed structs, so `actor.login` and `repo.name` read directly, and `actor.id` / `repo.id` are BIGINT. A value that doesn't fit the inferred type later goes to `_rescued_data` instead of being lost, so a non-empty `_rescued_data` is a signal that the upstream format changed.
- `created_at` stays a STRING: `inferColumnTypes` did not infer it as a timestamp. Silver converts it.
- Silver extracts payload fields per event type with explicit casts, for example `payload:ref::STRING` and `payload:push_id::BIGINT` for `PushEvent`. Typing and validation happen there, not in bronze.
- Because of variant's limits, anything to group or sort by has to be cast out of `payload` first, which silver does anyway.
- The bronze table can only be read by engines that support VARIANT. Reading it through other formats (for example UniForm) would need to be checked separately.
