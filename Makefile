IMAGE_NAME := gh-lakehouse-ingestion
DATA_DIR   := ingestion/data
VOLUME     ?= dbfs:/Volumes/workspace/bronze/gharchive_raw

.PHONY: build test lint upload

build:
	docker build -t $(IMAGE_NAME) ingestion/

test: build
	docker run --rm $(IMAGE_NAME)

lint: build
	docker run --rm $(IMAGE_NAME) ruff check .
	docker run --rm $(IMAGE_NAME) ruff format --check .

# Download START..END (inclusive) with gh-ingest, then upload every .json.gz in
# DATA_DIR to the volume. Missing hours (404) don't stop the upload, but the
# target still fails at the end so the gap isn't hidden. The Databricks profile
# comes from the CLI's own config (or DATABRICKS_CONFIG_PROFILE), not from here.
upload:
	@test -n "$(START)" || { echo "usage: make upload START=2026-10-01T00 [END=2026-10-01T23]"; exit 2; }
	@status=0; \
	uv run --directory ingestion gh-ingest --start $(START) $(if $(END),--end $(END)) --dest $(CURDIR)/$(DATA_DIR) || status=$$?; \
	for f in $(DATA_DIR)/*.json.gz; do \
		[ -e "$$f" ] || continue; \
		databricks fs cp "$$f" $(VOLUME)/ || exit $$?; \
	done; \
	exit $$status
