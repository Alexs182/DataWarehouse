"""Dagster code location. Phase 1: each asset wraps the existing CLI."""
import subprocess
import sys
from pathlib import Path

import dagster as dg

ROOT = Path(__file__).parent


def run_pipeline(context: dg.AssetExecutionContext, config: str) -> None:
    result = subprocess.run(
        [sys.executable, "main.py", "-c", config, "-e", "prod"],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    context.log.info(result.stdout)
    if result.returncode != 0:
        raise dg.Failure(
            f"main.py exited with code {result.returncode}",
            # exit code 2 is a config error, so retrying cannot help
            allow_retries=result.returncode != 2,
        )


@dg.asset(group_name="iss", retry_policy=dg.RetryPolicy(max_retries=2, delay=30))
def iss_now(context: dg.AssetExecutionContext) -> None:
    run_pipeline(context, "config/import/api/iss_now.yaml")


iss_now_schedule = dg.ScheduleDefinition(
    name="iss_now_schedule",
    target=dg.AssetSelection.assets(iss_now),
    cron_schedule="*/15 * * * *",  # match the CronJob it replaces
    execution_timezone="Europe/London",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

defs = dg.Definitions(assets=[iss_now], schedules=[iss_now_schedule])