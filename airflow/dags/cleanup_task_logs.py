"""Expire local task logs using the standalone scheduler's run completion times."""
from pathlib import Path
import os
import shutil
import sqlite3
from contextlib import closing

import pendulum
from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
     catchup=False, max_active_runs=1, is_paused_upon_creation=False)
def cleanup_task_logs():
    """Schedule housekeeping for the standalone Airflow log volume."""
    @task
    def remove_expired_logs():
        """Remove run directories after verifying a terminal state and seven elapsed days in scheduler metadata."""
        home = Path(os.environ["AIRFLOW_HOME"])
        # Only match Airflow's default task log layout, leaving processor logs alone.
        with closing(sqlite3.connect(f"file:{home}/airflow.db?mode=rw", uri=True, timeout=30)) as db:
            for folder in (home / "logs").glob("dag_id=*/run_id=*"):
                if folder.is_symlink() or folder.parent.is_symlink() or not folder.is_dir():
                    continue
                dag_id = folder.parent.name.removeprefix("dag_id=")
                run_id = folder.name.removeprefix("run_id=")
                # Serialize this check with a concurrent clear/requeue of the run.
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    expired = db.execute("""
                        SELECT 1 FROM dag_run WHERE dag_id=? AND run_id=?
                          AND state IN ('success', 'failed')
                          AND julianday(end_date) <= julianday('now', '-7 days')
                    """, (dag_id, run_id)).fetchone()
                    if expired:
                        shutil.rmtree(folder)

    remove_expired_logs()


cleanup_task_logs()
