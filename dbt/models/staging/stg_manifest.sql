-- One row per GH Archive file. A dbt source can't point at files, so this view reads them.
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
