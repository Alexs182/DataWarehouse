"""Dagster code location. To add a source, add one line to SOURCES."""
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import dagster as dg

ROOT = Path(__file__).parent


@dataclass(frozen=True)
class Source:
    name: str   # asset name, and config/import/api/<name>.yaml
    group: str
    cron: str

    @property
    def config(self) -> str:
        return f"config/import/api/{self.name}.yaml"


SOURCES = [
    Source("iss_now", group="iss", cron="0 * * * *"),
]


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


def build_asset(source: Source) -> dg.AssetsDefinition:
    @dg.asset(
        name=source.name,
        group_name=source.group,
        retry_policy=dg.RetryPolicy(max_retries=2, delay=30),
    )
    def _asset(context: dg.AssetExecutionContext) -> None:
        run_pipeline(context, source.config)

    return _asset


def build_schedule(source: Source) -> dg.ScheduleDefinition:
    return dg.ScheduleDefinition(
        name=f"{source.name}_schedule",
        target=dg.AssetSelection.assets(source.name),
        cron_schedule=source.cron,
        execution_timezone="Europe/London",
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


defs = dg.Definitions(
    assets=[build_asset(s) for s in SOURCES],
    schedules=[build_schedule(s) for s in SOURCES],
)