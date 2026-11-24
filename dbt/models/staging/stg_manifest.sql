-- One row per GH Archive file, from the manifests gh-ingest writes next to each
-- download (CP9a). A dbt source can't point at files, so this view reads them.
-- The schema is given explicitly so types don't depend on inference (hour would
-- otherwise come back as a string).
select
    file,
    to_timestamp(hour)  as hour,
    records,
    bytes,
    sha256
from read_files(
    '/Volumes/workspace/bronze/gharchive_manifest/',
    format => 'json',
    schema => 'file STRING, hour STRING, records BIGINT, bytes BIGINT, sha256 STRING'
)
