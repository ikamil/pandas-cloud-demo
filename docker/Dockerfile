# Production Airflow image for the analytics data pipeline.
#
# Based on Apache Airflow with Python 3.7.
# Includes: pandas, Snowflake connector, Great Expectations,
#            Chrome headless (for web scraping/screenshots).

FROM apache/airflow:1.10.12-python3.7

USER root

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libffi-dev \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Chrome headless (for report screenshots)
RUN apt-get update && apt-get install -y --no-install-recommends \
    chromium \
    chromium-driver \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy and install Python dependencies
COPY Pipfile Pipfile.lock ./
RUN pip install pipenv && pipenv install --system --deploy

# Copy application code
COPY dags/ ${AIRFLOW_HOME}/dags/
COPY pipeline/ ${AIRFLOW_HOME}/pipeline/
COPY great_expectations/ ${AIRFLOW_HOME}/great_expectations/
COPY data_vault_config/ ${AIRFLOW_HOME}/data_vault_config/
COPY alembic/ ${AIRFLOW_HOME}/alembic/

# Custom entrypoint: initialize DB, create connections, start scheduler
COPY docker/entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
