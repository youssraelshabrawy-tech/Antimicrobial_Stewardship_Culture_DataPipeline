FROM astrocrpublic.azurecr.io/runtime:3.3-12
# Create an isolated Python environment for dbt
RUN python -m venv /usr/local/airflow/dbt_venv

# Install dbt with DuckDB adapter
RUN /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-duckdb

