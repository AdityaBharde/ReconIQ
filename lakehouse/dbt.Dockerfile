FROM python:3.12-slim
WORKDIR /opt/reconiq
COPY warehouse/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY warehouse ./warehouse
USER 65534
ENTRYPOINT ["dbt", "build", "--project-dir", "/opt/reconiq/warehouse", "--profiles-dir", "/opt/reconiq/warehouse", "--target-path", "/tmp/dbt-target", "--log-path", "/tmp/dbt-logs"]
