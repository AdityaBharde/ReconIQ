"""Local single-host DAG. Mount the project at /opt/reconiq."""
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG('reconiq',start_date=datetime(2025,1,1,tzinfo=timezone.utc),
         schedule='@daily',catchup=False,max_active_runs=1,
         default_args={'retries':2,'retry_delay':timedelta(minutes=2)}) as dag:
    def task(name,cmd):
        return BashOperator(task_id=name,bash_command='cd /opt/reconiq && '+cmd,
                            env={'BATCH':'{{ ds_nodash }}'},append_env=True,do_xcom_push=False)
    generate=task('generate','python simulate.py work/input/$BATCH 100000 $BATCH')
    process=task('process','python recon.py run daily$BATCH work/input/$BATCH scheduler')
    verify=task('verify','python check_labels.py daily$BATCH work/input/$BATCH')
    generate >> process >> verify

