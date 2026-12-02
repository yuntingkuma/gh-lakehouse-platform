#!/usr/bin/env bash
# Download START..END (inclusive) into DEST and upload the files and their manifests.
# Missing hours (404) don't stop the upload, but the script still exits non-zero.
set -u

if [ $# -ne 3 ]; then
    echo "usage: $0 START END DEST (e.g. 2026-11-30T00 2026-11-30T23 data/2026-11-30)" >&2
    exit 2
fi
start=$1
end=$2
dest=$3
gh_ingest=${GH_INGEST:-gh-ingest}
raw_volume=${RAW_VOLUME:?set RAW_VOLUME}
manifest_volume=${MANIFEST_VOLUME:?set MANIFEST_VOLUME}

status=0
"$gh_ingest" --start "$start" --end "$end" --dest "$dest" || status=$?
for f in "$dest"/*.json.gz; do
    [ -e "$f" ] || continue
    databricks fs cp "$f" "$raw_volume/" || exit $?
done
for m in "$dest"/*.manifest.json; do
    [ -e "$m" ] || continue
    databricks fs cp --overwrite "$m" "$manifest_volume/" || exit $?
done
exit "$status"
