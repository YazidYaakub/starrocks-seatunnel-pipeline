"""Starts one Batch of the Modern pipeline every minute (ADR 0003).

max_active_runs=1 means Batches never overlap; catchup=False means a slow
Batch is followed by the next scheduled one rather than a backlog.
"""

from datetime import datetime

from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="seatunnel_batches",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["pipeline-demo"],
)
def seatunnel_batches():
    @task(retries=0)
    def run_batch():
        from pipeline_demo.batch import run_batch

        cutoff = get_current_context()["data_interval_end"].replace(tzinfo=None)
        result = run_batch(cutoff)
        return {"batch": result.number, "read": result.documents_read, "written": result.documents_written}

    run_batch()


seatunnel_batches()
