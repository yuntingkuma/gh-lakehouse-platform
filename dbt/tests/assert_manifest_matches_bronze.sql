-- Every manifest's record count equals the bronze rows loaded from that file, and
-- every bronze file has a manifest. Bronze is compared, not silver: it keeps the raw
-- files' duplicates, so its count per file is the file's own count.
with manifest as (
    select file, records
    from {{ ref('stg_manifest') }}
),

bronze as (
    select
        regexp_extract(_ingest_source_file, '([^/]+)$', 1)  as file,
        count(*)                                           as rows_loaded
    from {{ source('bronze', 'events') }}
    group by 1
)

select
    coalesce(m.file, b.file)  as file,
    m.records,
    b.rows_loaded
from manifest as m
full outer join bronze as b
    on m.file = b.file
where m.records is null           -- loaded into bronze, but no manifest
    or b.rows_loaded is null      -- manifest, but nothing loaded
    or m.records <> b.rows_loaded -- both, but the counts differ
