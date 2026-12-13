from datetime import datetime, timedelta

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator  # Airflow 3
except ImportError:
    from airflow.operators.python import PythonOperator  # Airflow 2

from Velib.velib_fetcher import SOURCES, check_raw_files, fetch_to_raw

with DAG(
    "velib_pipeline",
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    schedule="*/5 * * * *",  # every 5 minutes
    start_date=datetime(2026, 12, 13),
    catchup=False,  # live data cannot be backfilled
    max_active_runs=1,
    tags=["big-data-project"],
) as dag:
    # Dynamic tasks: one fetch task per source, all using the same function
    fetch_tasks = [
        PythonOperator(
            task_id=f"fetch_{name}",
            python_callable=fetch_to_raw,
            op_kwargs={"url": url, "group": group, "table": table},
        )
        for name, (url, group, table) in SOURCES.items()
    ]

    # Join: waits for all 3 fetch tasks
    check = PythonOperator(
        task_id="check_raw_files",
        python_callable=check_raw_files,
        op_kwargs={"expected": len(SOURCES)},
    )

    fetch_tasks >> check