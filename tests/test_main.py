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


def stage(name, stage_type="connector", **fields):
    return {"stage_name": name, "stage_type": stage_type, "execution_options": {}, "read_options": {}, **fields}


def extract(**fields):
    return stage("extract", connector_type="http", **fields)


def load(**fields):
    return stage("load", connector_type="mongo", operation_type="write", **fields)


def make_runner(*stages, only=None, dry_run=False):
    args = {"dry_run": dry_run, "dry_run_file_path": None, "stage": only, "environment": "dev"}
    return main.Run({"job_name": "test_job", "stages": list(stages)}, args)


@pytest.fixture
def connector(monkeypatch):
    """Stand-in for every connector."""
    instance = MagicMock()
    instance.run.return_value = pd.DataFrame({"a": [1, 2]})
    connector_class = MagicMock(return_value=instance)
    monkeypatch.setattr(main, "get_connector", MagicMock(return_value=connector_class))
    return instance


@pytest.fixture
def run(connector):
    """Execute a job and return the names of the stages sent to a connector."""

    def _run(*stages, **options):
        make_runner(*stages, **options).execute()
        return [c.kwargs["config"]["stage_name"] for c in connector.run.call_args_list]

    return _run


def test_runs_stages_in_order_and_passes_data_on(run, connector):
    assert run(extract(), load()) == ["extract", "load"]
    assert len(connector.run.call_args.kwargs["dataframe"]) == 2


@pytest.mark.parametrize(
    ("load_fields", "options", "expected"),
    [
        ({"execution_options": {"is_active": False}}, {}, ["extract"]),
        ({}, {"dry_run": True}, ["extract"]),
        ({}, {"only": "load"}, ["load"]),
    ],
    ids=["inactive_stage", "dry_run_skips_writes", "stage_override"],
)
def test_stage_selection(run, load_fields, options, expected):
    assert run(extract(), load(**load_fields), **options) == expected


@pytest.mark.parametrize(
    ("stages", "only"),
    [([], None), ([extract()], "nope"), ([stage("x", "bad")], None)],
    ids=["no_stages", "unknown_override", "unknown_stage_type"],
)
def test_bad_stages_raise_config_error(run, stages, only):
    with pytest.raises(ConfigError):
        run(*stages, only=only)


def test_connector_errors_propagate(run, connector):
    connector.run.side_effect = RuntimeError("boom")
    with pytest.raises(RuntimeError, match="boom"):
        run(extract())


def test_empty_transform_gives_a_dataframe(connector):
    connector.run.return_value = pd.DataFrame()
    runner = make_runner(extract(), stage("t", "transform"))
    runner.execute()
    assert isinstance(runner.dataframe, pd.DataFrame)


def test_get_config_reads_yaml(tmp_path):
    path = tmp_path / "job.yaml"
    path.write_text("job_name: my_job\n")
    assert main.get_config(str(path), MagicMock()) == {"job_name": "my_job"}


@pytest.mark.parametrize("content", [None, "a: [unclosed"], ids=["missing", "invalid_yaml"])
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