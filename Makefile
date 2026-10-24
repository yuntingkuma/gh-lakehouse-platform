IMAGE_NAME := gh-lakehouse-ingestion

.PHONY: build test lint

build:
	docker build -t $(IMAGE_NAME) ingestion/

test: build
	docker run --rm $(IMAGE_NAME)

lint: build
	docker run --rm $(IMAGE_NAME) ruff check .
	docker run --rm $(IMAGE_NAME) ruff format --check .
