"""dex_pipeline.py: Assignment 05, orchestrate the swap pipeline.

    extract_swaps ──▶ dbt_run ──▶ dbt_test

1. extract_swaps : runs `python extract_swap.py --from-block X --to-block Y`
                   (host `_Extract/` -> container /opt/airflow/Extract)
2. dbt_run       : `dbt run` on the dbt project
                   (host `_Transformation/` -> container /opt/airflow/dbt_project)
3. dbt_test      : `dbt test`, a separate task so a data failure is its own red task

Requirements:
1. Schedule : cron "0 6 * * *" (every day at 06:00 UTC)
2. State    : params expose from_block and to_block, editable in the trigger dialog
3. Retries  : extract_swaps has retries=2 and retry_delay=2 minutes
4. Alert    : on_failure_callback posts dag_id, task_id, run_id and the block range
              to Slack through the incoming webhook in SLACK_WEBHOOK_URL (.env)

To test the alert, trigger with simulate_failure = true: extract_swaps exits 1,
retries twice, then fails and the Slack message goes out.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag

log = logging.getLogger(__name__)

EXTRACT_DIR = "/opt/airflow/Extract"
DBT_DIR = "/opt/airflow/dbt_project"

DEFAULT_FROM_BLOCK = 19_000_000
DEFAULT_TO_BLOCK = 19_000_100


def notify_slack_on_failure(context) -> None:
    """on_failure_callback: post the failed task's details to Slack."""
    ti = context["ti"]
    params = context.get("params") or {}
    lines = [
        ":red_circle: *Airflow task failed*",
        f"*dag_id:* `{ti.dag_id}`",
        f"*task_id:* `{ti.task_id}`",
        f"*run_id:* `{context.get('run_id') or ti.run_id}`",
        f"*block range:* {params.get('from_block')} to {params.get('to_block')}",
        f"*try:* {ti.try_number}",
    ]
    exc = context.get("exception")
    if exc:
        lines.append(f"*error:* `{str(exc)[:300]}`")
    text = "\n".join(lines)

    webhook = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook:
        log.warning("SLACK_WEBHOOK_URL is not set. Alert not sent:\n%s", text)
        return
    req = urllib.request.Request(
        webhook,
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            log.info("Slack alert sent, status %s", resp.status)
    except Exception as exc:
        log.error("Slack alert failed: %s", exc)


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_slack_on_failure,
}


@dag(
    dag_id="dex_pipeline",
    description="Extract Uniswap V3 swaps, then dbt run and dbt test, with Slack alerts on failure",
    schedule="0 6 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["assignment", "uniswap", "dbt"],
    params={
        "from_block": Param(DEFAULT_FROM_BLOCK, type="integer"),
        "to_block": Param(DEFAULT_TO_BLOCK, type="integer"),
        "simulate_failure": Param(False, type="boolean"),
    },
)
def dex_pipeline():
    extract_swaps = BashOperator(
        task_id="extract_swaps",
        cwd=EXTRACT_DIR,
        bash_command=(
            "{% if params.simulate_failure %}"
            "echo 'simulate_failure is on, failing on purpose to test the Slack alert' && exit 1"
            "{% else %}"
            "python extract_swap.py "
            "--from-block {{ params.from_block }} "
            "--to-block {{ params.to_block }}"
            "{% endif %}"
        ),
        retries=2,
        retry_delay=timedelta(minutes=2),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        cwd=DBT_DIR,
        bash_command="dbt run --profiles-dir . --project-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        cwd=DBT_DIR,
        bash_command="dbt test --profiles-dir . --project-dir .",
    )

    extract_swaps >> dbt_run >> dbt_test


dex_pipeline()
