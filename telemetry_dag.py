import os
from datetime import datetime, timedelta, timezone

import pandas as pd

try:
    from airflow.models import DAG
    from airflow.operators.python import PythonOperator
    from airflow.utils.trigger_rule import TriggerRule
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False

def extract(**kwargs):
    exec_date = kwargs["ds"]
    os.makedirs(f"data/raw/date={exec_date}",exist_ok=True)
    data = {
        "vehicle_id":["Y0001", "Y0002", "Y0003"],
        "date":[exec_date]*3,
        "battery_temp":[42, 53, 87]
        }
    df = pd.DataFrame(data)
    df.to_parquet(f"data/raw/date={exec_date}/data.parquet")


def transform(**kwargs):
    exec_date = kwargs["ds"]
    df_trans = pd.read_parquet(f"data/raw/date={exec_date}/data.parquet")
    df_trans_avg = df_trans.groupby(["vehicle_id"])[["battery_temp"]].mean()
    os.makedirs(f"data/processed/date={exec_date}", exist_ok=True)
    df_trans_avg.to_parquet(f"data/processed/date={exec_date}/data.parquet")

def load(**kwargs):
    exec_date = kwargs["ds"]
    df_processed = pd.read_parquet(f"data/processed/date={exec_date}/data.parquet")
    print(f"The Date: {exec_date}")
    print(f"Number of vehicles: {len(df_processed)}")
    print(f"Min and max battery temps are {df_processed['battery_temp'].min()} and {df_processed['battery_temp'].max()}")

def notify(**kwargs):
    exec_date = kwargs["ds"]
    print(f"Pipeline failed for date: {exec_date}")

default_args = {
    "owner" : "Dhanush Dayanand",
    "email" : "ddayanand@tesla.com",
    "start_date" : datetime(2026, 7, 15, tzinfo=timezone.utc),
    "email_on_failure" : True,
    "email_on_retry" : False,
    "retries" : 2,
    "retry_delay" : timedelta(minutes = 5),
    }

if AIRFLOW_AVAILABLE:
    dag = DAG(
        dag_id = "telemetry_etl_pipeline",
        default_args = default_args,
        schedule_interval = "0 0 * * *",
        catchup = False
        )

    extract_task = PythonOperator(
        task_id="data_extract",
        python_callable = extract,
        dag=dag
        )

    transform_task = PythonOperator(
        task_id="data_transform",
        python_callable=transform,
        dag=dag
        )

    load_task =PythonOperator(
        task_id="data_load",
        python_callable=load,
        dag=dag
        )

    notify_task = PythonOperator(
        task_id="failure_notify",
        python_callable=notify,
        trigger_rule=TriggerRule.ONE_FAILED,
        dag=dag
        )

    extract_task >> transform_task >> load_task
    [extract_task, transform_task, load_task] >> notify_task



if __name__ == "__main__":                                                                                             
      ctx = {"ds": "2026-07-17"}                                                                                         
      extract(**ctx)                                                                                                     
      transform(**ctx)                                      
      load(**ctx)
