"""Daily Spark batch with a service maker. Human approval remains outside Airflow."""
from datetime import datetime,timedelta,timezone
from airflow import DAG
from airflow.operators.bash import BashOperator


def failure(context):
    from pathlib import Path
    import json
    event=dict(severity='ERROR',task=context['task_instance'].task_id,
               batch=context['ds_nodash'],run_id=context['run_id'])
    with Path('/opt/reconiq/work/alerts.jsonl').open('a') as out:
        out.write(json.dumps(event)+'\n')


with DAG('reconiq', start_date=datetime(2025,1,1,tzinfo=timezone.utc),
         schedule='@daily',catchup=False,max_active_runs=1,
         default_args={'retries':2,'retry_delay':timedelta(seconds=30),
                       'on_failure_callback':failure}) as dag:
    def task(name,cmd):
        return BashOperator(task_id=name,bash_command='cd /opt/reconiq && '+cmd,
                            env={'BATCH':'{{ ds_nodash }}'},append_env=True,do_xcom_push=False)
    generate=task('generate','python simulate.py work/input/$BATCH 100000 $BATCH')
    process=task('spark_etl','python scheduled.py $BATCH')
    verify=task('check_labels','python check_labels.py daily$BATCH work/input/$BATCH')
    generate >> process >> verify
