# Airflow plus everything the gh-lakehouse DAG calls: the Databricks provider (task 2),
# gh-ingest and the databricks CLI (task 1), and dbt (task 3).
# Built from the repo root: see the build section in docker-compose.yaml.
FROM apache/airflow:3.4.0

# Same pinned uv as ingestion/Dockerfile
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /bin/uv
ENV UV_NO_CACHE=1 \
    UV_LINK_MODE=copy

# 1. Databricks provider, in Airflow's own environment, pinned like everything else here.
#    Pinning apache-airflow too stops pip from changing the Airflow version (the docs' pattern).
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "apache-airflow-providers-databricks==7.25.0"

# 2. databricks CLI, same version as on the laptop. The image has no unzip, so Python
#    extracts the release zip (zipfile drops the exec bit, hence install -m 755).
ARG TARGETARCH
ARG DATABRICKS_CLI_VERSION=1.22.1
RUN curl -fsSL -o /tmp/cli.zip \
      "https://github.com/databricks/cli/releases/download/v${DATABRICKS_CLI_VERSION}/databricks_cli_${DATABRICKS_CLI_VERSION}_linux_${TARGETARCH}.zip" \
    && python -c "import zipfile; zipfile.ZipFile('/tmp/cli.zip').extractall('/tmp/cli')" \
    && install -m 755 /tmp/cli/databricks /home/airflow/.local/bin/databricks \
    && rm -rf /tmp/cli.zip /tmp/cli

# 3. gh-ingest and dbt, each in its own venv built from its uv.lock: their pins never mix
#    with Airflow's, and the versions match what runs on the laptop.
COPY --chown=airflow:root ingestion/pyproject.toml ingestion/uv.lock ingestion/README.md /home/airflow/src/ingestion/
COPY --chown=airflow:root ingestion/src /home/airflow/src/ingestion/src
RUN UV_PROJECT_ENVIRONMENT=/home/airflow/venvs/ingest \
    uv sync --locked --no-dev --no-editable --project /home/airflow/src/ingestion

COPY --chown=airflow:root dbt/pyproject.toml dbt/uv.lock /home/airflow/src/dbt/
RUN UV_PROJECT_ENVIRONMENT=/home/airflow/venvs/dbt \
    uv sync --locked --no-install-project --project /home/airflow/src/dbt
