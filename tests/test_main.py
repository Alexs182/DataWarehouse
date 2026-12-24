import logging
import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

import main
from connectors.exceptions import ConfigError

ROOT = Path(__file__).resolve().parents[1]

EXTRACT = {"stage_name": "extract", "stage_type": "connector", "connector_type": "http"}
LOAD = {
    "stage_name": "load",
    "stage_type": "connector",
    "connector_type": "mongo",
    "operation_type": "write",
}


def make_runner(stages, stage=None, dry_run=False):
    args = {"dry_run": dry_run, "dry_run_file_path": None, "stage": stage}
    return main.Run({"job_name": "test_job", "stages": stages}, args)


@pytest.fixture
def connector(monkeypatch):
    """Stand-in for every connector; records the stages it was asked to run."""
    instance = MagicMock()
    instance.run.return_value = pd.DataFrame({"a": [1, 2]})
    factory = MagicMock(return_value=MagicMock(return_value=instance))
    monkeypatch.setattr(main, "get_connector", factory)
    return instance


def stages_run(connector):
    return [c.kwargs["config"]["stage_name"] for c in connector.run.call_args_list]


def test_runs_stages_in_order_and_passes_data_on(connector):
    make_runner([EXTRACT, LOAD]).execute()
    assert stages_run(connector) == ["extract", "load"]
    assert len(connector.run.call_args.kwargs["dataframe"]) == 2


def test_inactive_stage_is_skipped(connector):
    make_runner([EXTRACT, {**LOAD, "is_active": False}]).execute()
    assert stages_run(connector) == ["extract"]


def test_dry_run_skips_writes(connector):
    make_runner([EXTRACT, LOAD], dry_run=True).execute()
    assert stages_run(connector) == ["extract"]


def test_stage_override(connector):
    make_runner([EXTRACT, LOAD], stage="load").execute()
    assert stages_run(connector) == ["load"]


@pytest.mark.parametrize(
    ("stages", "stage"),
    [([], None), ([EXTRACT], "nope"), ([{"stage_name": "x", "stage_type": "bad"}], None)],
)
def test_bad_stages_raise_config_error(stages, stage):
    with pytest.raises(ConfigError):
        make_runner(stages, stage=stage).execute()


def test_connector_errors_propagate(connector):
    connector.run.side_effect = RuntimeError("boom")
    with pytest.raises(RuntimeError, match="boom"):
        make_runner([EXTRACT]).execute()


def test_empty_transform_gives_a_dataframe(connector):
    connector.run.return_value = pd.DataFrame()
    runner = make_runner([EXTRACT, {"stage_name": "t", "stage_type": "transform"}])
    runner.execute()
    assert isinstance(runner.dataframe, pd.DataFrame)


def test_get_config_reads_yaml(tmp_path):
    path = tmp_path / "job.yaml"
    path.write_text("job_name: my_job\n")
    assert main.get_config(str(path), MagicMock()) == {"job_name": "my_job"}


@pytest.mark.parametrize("content", [None, "a: [unclosed"])
def test_get_config_raises_config_error(tmp_path, content):
    path = tmp_path / "job.yaml"
    if content:
        path.write_text(content)
    with pytest.raises(ConfigError):
        main.get_config(str(path), MagicMock())


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        ("debug", logging.DEBUG),
        ("warning", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("verbose", logging.INFO),
        (None, logging.INFO),
    ],
)
def test_setup_logs_level(monkeypatch, level, expected):
    logger = logging.getLogger("main")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "level", logger.level)
    assert main.setup_logs(level, "test_job", "test").level == expected


@pytest.mark.parametrize("argv", [["-e", "prod"], ["-c", "cfg.yaml"]])
def test_config_and_environment_are_required(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", ["prog", *argv])
    with pytest.raises(SystemExit):
        main.add_args()


def test_args_parsed(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["prog", "-c", "cfg.yaml", "-e", "prod"])
    args = main.add_args()
    assert (args.config, args.environment, args.loglevel) == ("cfg.yaml", "prod", None)


def test_config_error_exits_with_code_2():
    # definitions.py relies on this to skip retries
    result = subprocess.run(
        [sys.executable, "main.py", "-c", "missing.yaml", "-e", "test"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 2