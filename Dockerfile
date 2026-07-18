FROM apache/airflow:2.10.2-python3.11

USER root
# Install basic build utilities if needed
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
# Upgrade pip
RUN pip install --no-cache-dir --upgrade pip

# Force the stable 1.8 legacy core and adapter branch.
RUN pip install --no-cache-dir \
    "dlt[postgres]" \
    "dbt-core==1.8.9" \
    "dbt-postgres==1.8.2"

# Install astronomer-cosmos
RUN pip install --no-cache-dir \
    "astronomer-cosmos>=1.6.0,<1.16"

# Keep protobuf on the dbt-compatible 5.x line so dbt-core's event serializer
# can call MessageToJson(always_print_fields_with_no_presence=...)
RUN pip install --no-cache-dir --upgrade --force-reinstall \
    "protobuf>=5,<6"