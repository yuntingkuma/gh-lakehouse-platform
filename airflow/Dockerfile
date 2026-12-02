# Airflow plus what the DAG calls. Build context: the repo root (see docker-compose.yaml).
FROM apache/airflow:3.4.0

COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /bin/uv
ENV UV_NO_CACHE=1 \
    UV_LINK_MODE=copy

# pinning apache-airflow keeps pip from changing the Airflow version
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "apache-airflow-providers-databricks==7.25.0"

# no unzip in the image; zipfile drops the exec bit, hence install -m 755
ARG TARGETARCH
ARG DATABRICKS_CLI_VERSION=1.22.1
RUN curl -fsSL -o /tmp/cli.zip \
      "https://github.com/databricks/cli/releases/download/v${DATABRICKS_CLI_VERSION}/databricks_cli_${DATABRICKS_CLI_VERSION}_linux_${TARGETARCH}.zip" \
    && python -c "import zipfile; zipfile.ZipFile('/tmp/cli.zip').extractall('/tmp/cli')" \
    && install -m 755 /tmp/cli/databricks /home/airflow/.local/bin/databricks \
    && rm -rf /tmp/cli.zip /tmp/cli

# separate venvs from each uv.lock, so their pins never mix with Airflow's
COPY --chown=airflow:root ingestion/pyproject.toml ingestion/uv.lock ingestion/README.md /home/airflow/src/ingestion/
COPY --chown=airflow:root ingestion/src /home/airflow/src/ingestion/src
RUN UV_PROJECT_ENVIRONMENT=/home/airflow/venvs/ingest \
    uv sync --locked --no-dev --no-editable --project /home/airflow/src/ingestion

COPY --chown=airflow:root dbt/pyproject.toml dbt/uv.lock /home/airflow/src/dbt/
RUN UV_PROJECT_ENVIRONMENT=/home/airflow/venvs/dbt \
    uv sync --locked --no-install-project --project /home/airflow/src/dbt
