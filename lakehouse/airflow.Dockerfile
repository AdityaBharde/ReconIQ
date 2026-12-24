FROM reconiq-bronze:local AS spark
FROM apache/airflow:2.10.5-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
COPY --from=spark /opt/spark /opt/spark
COPY --from=spark /opt/bronze /opt/bronze
ARG INSTALL_DBT=false
COPY warehouse/requirements.txt /tmp/dbt-requirements.txt
RUN if [ "$INSTALL_DBT" = true ]; then python -m venv /opt/dbt && /opt/dbt/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt; fi
ENV PYTHONPATH=/opt/lake
RUN useradd -r -u 185 -g 0 -d /opt/airflow -M -s /bin/bash spark && mkdir -p /opt/airflow/logs && chgrp -R 0 /opt/airflow && chmod -R g+rwX /opt/airflow
USER airflow
