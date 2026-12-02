IMAGE_NAME := gh-lakehouse-ingestion
DATA_DIR   := ingestion/data
VOLUME     ?= dbfs:/Volumes/workspace/bronze/gharchive_raw
MANIFESTS  ?= dbfs:/Volumes/workspace/bronze/gharchive_manifest

.PHONY: build test lint upload

build:
	docker build -t $(IMAGE_NAME) ingestion/

test: build
	docker run --rm $(IMAGE_NAME)

lint: build
	docker run --rm $(IMAGE_NAME) ruff check .
	docker run --rm $(IMAGE_NAME) ruff format --check .

# Download START..END (inclusive) and upload the files and their manifests.
# Missing hours (404) don't stop the upload, but the target still fails at the end.
upload:
	@test -n "$(START)" || { echo "usage: make upload START=2026-10-01T00 [END=2026-10-01T23]"; exit 2; }
	@RAW_VOLUME=$(VOLUME) MANIFEST_VOLUME=$(MANIFESTS) \
	uv run --directory ingestion bash $(CURDIR)/scripts/download_upload.sh \
		$(START) $(or $(END),$(START)) $(CURDIR)/$(DATA_DIR)
