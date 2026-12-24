"""Run one Delta writer per dataset using Airflow's pools."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import time
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

SPARK = "/opt/spark/bin/spark-submit --master local[2]"

def notify_failure(context):
    ti = context["task_instance"]
    body = json.dumps({"text": f"ReconIQ {ti.dag_id}/{ti.task_id} failed on run {ti.run_id}."})
    print(body)
    url = os.getenv("LAKE_ALERT_WEBHOOK")
    if url:
        with urlopen(Request(url, body.encode(), {"Content-Type": "application/json"}), timeout=10):
            pass

with DAG("reconiq_lakehouse", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
         schedule="@hourly", catchup=False, max_active_runs=1,
         default_args={"retries": 3, "retry_delay": timedelta(minutes=1),
                       "retry_exponential_backoff": True, "execution_timeout": timedelta(minutes=30),
                       "on_failure_callback": notify_failure}):
    silver = BashOperator(task_id="silver", bash_command=f"{SPARK} /opt/lake/lakehouse/batch.py silver",
                          pool="lakehouse_writer")
    gold = BashOperator(task_id="reconcile", bash_command=f"{SPARK} /opt/lake/lakehouse/batch.py gold",
                        pool="lakehouse_writer")
    silver >> gold
    if os.getenv("LAKE_DBT_ENABLED") == "true":
        dbt = BashOperator(
            task_id="warehouse_models_and_tests", pool="lakehouse_writer",
            bash_command=(
                'test -n "$RECONIQ_ATHENA_WORKGROUP" && test -n "$RECONIQ_ANALYTICS_BUCKET" && '
                "exec /opt/dbt/bin/dbt build --project-dir /opt/lake/warehouse "
                "--profiles-dir /opt/lake/warehouse --target-path /tmp/reconiq-dbt --log-path /tmp/reconiq-dbt-logs"
            ),
        )
        gold >> dbt

with DAG("reconiq_delta_maintenance", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
         schedule="37 3 * * 0", catchup=False, max_active_runs=1,
         default_args={"on_failure_callback": notify_failure}):
    BashOperator(task_id="compact_and_vacuum",
                 bash_command=f"{SPARK} /opt/lake/lakehouse/maintenance.py", pool="lakehouse_writer")


def check_stream():
    path = Path("/lake/observability/bronze.json")
    progress = json.loads(path.read_text())
    if time.time() - progress["last_batch_timestamp"] > 300:
        raise RuntimeError("Bronze has not reported a batch in five minutes")


if os.getenv("LAKE_MONITOR_STREAM") == "true":
    with DAG("reconiq_stream_freshness", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
             schedule="*/5 * * * *", catchup=False, max_active_runs=1,
             default_args={"on_failure_callback": notify_failure}):
        PythonOperator(task_id="check_spark_progress", python_callable=check_stream)
