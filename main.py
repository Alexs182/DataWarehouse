
import argparse
import importlib
import logging
import os
import sys
from typing import Any

#from pythonjsonlogger.json import JsonFormatter
import pandas as pd
import yaml
from dotenv import load_dotenv

from connectors import get_connector, get_state_store
from connectors.common.mapping import load_mapper, map_data
from utils.job_config import ConfigError, load_pipeline_config


class Run:
    def __init__(self, config, args: dict[str, Any]):
        self.dry_run = args['dry_run']
        self.dry_run_file_path = args['dry_run_file_path']
        self.stage = args['stage']
        self.environment = args['environment']

        self.pipeline_config = config
        self.job_name = self.pipeline_config['job_name']

        self.dataframe = pd.DataFrame()

        self.logger = logging.getLogger(__name__)
        self._log_start()


    def execute(self):
        stages = self.pipeline_config.get('stages')
        if not stages:
            msg = ("Invalid config file missing 'stages' block.")
            raise ConfigError(msg)

        # Overide to execute single stage from pipeline
        if self.stage:
            stages = [s for s in stages if s.get('stage_name') == self.stage]
            if not stages:
                msg = f"Override stage_name: {self.stage} not found in config."
                raise ConfigError(msg)

        stage_names = [s.get('stage_name', 'UNNAMED') for s in stages]
        self.logger.info(f"Execution identified {len(stage_names)} to run: {', '.join(stage_names)}")

        try:
            for stage in stages:
                stage = {**stage, "environment": self.environment}

                execution_options = stage.get('execution_options')

                stage_name = stage.get('stage_name')
                self.logger.info(f"Starting Execution of stage: {stage.get('stage_name', 'UNNAMED')}")

                # Check if the pipeline stage is enabled, primarily for development
                if (execution_options or {}).get("is_active") is False:
                    self.logger.info(f"Stage {stage_name} is inactive.")
                    continue  

                match stage.get('stage_type'):
                    case "connector":
                        

                        # bypass write operations in dry run
                        if stage.get('operation_type') == "write" and self.dry_run:
                            self.logger.info(f"Stage {stage_name} bypassing write operation due to dry run mode active")
                            continue

                        if execution_options.get('reads_watermark') is True:
                            statestore = get_state_store("statestore")(logger=self.logger)
                            watermark = statestore.load(
                                pipeline=self.job_name, 
                                config=stage
                            )
                            stage = {**stage, "since": watermark}

                        connector = get_connector(stage['connector_type'])(logger=self.logger)
                        self.dataframe = connector.run(config=stage, dataframe=self.dataframe)

                        # Internal watermarking for internal mongo reads
                        if execution_options.get('writes_watermark') is True and not self.dataframe.empty:
                            statestore = get_state_store("statestore")(logger=self.logger)
                            statestore.save(
                                pipeline=self.job_name, 
                                watermark=self.dataframe["event_ingested_timestamp"].max().to_pydatetime(), 
                                config=stage
                            )

                        # External watermarking for external system reads
                        read_options = stage.get('read_options', {})
                        incremental = read_options.get('incremental')
                        if incremental and not self.dataframe.empty:
                            value = self.dataframe[incremental.get('column')].max()
                            if pd.notna(value):
                                if isinstance(value, pd.Timestamp):
                                    value = value.to_pydatetime()
                                elif hasattr(value, 'item'):
                                    value = value.item()  # numpy types can't go into Mongo

                                statestore = get_state_store("statestore")(logger=self.logger)
                                statestore.save(
                                    pipeline=incremental.get('state_key'),
                                    watermark=value,
                                    config=stage 
                                )

                    case "transform":
                        mapper = stage.get("mapper")
                        mapper = load_mapper(mapper, self.logger) if mapper else None

                        self.dataframe = map_data(mapper=mapper, logger=self.logger, records=self.dataframe)

                    case _:
                        msg = f"Invalid stage_type in stage: {stage_name}"
                        raise ConfigError(msg)


                # If the pipeline execution is in debug mode each stage's output
                # is printed to screen
                if self.dry_run:
                    self._dry_run(stage_name)
                

        except Exception:
            self.logger.exception("Job failed")
            self._log_end(success=False)
            raise

        self._log_end(success=True, records_processed=len(self.dataframe))

    def _dry_run(self, stage_name: str):
        print(self.dataframe.to_string())

        if self.dry_run_file_path:
            self.dataframe.to_json(os.path.join(self.dry_run_file_path, f"{stage_name}.json"))

    @staticmethod
    def _get_module(module_source: str, module_type: str):
        mod_name = f"{module_source}.{module_type}"
        module = importlib.import_module(mod_name)
        return module

    def _log_start(self):
        self.logger.info(f"Starting job: {self.job_name}")
        self.logger.debug(f"Config: {self.pipeline_config}")

    def _log_end(self, success: bool, records_processed: int = 0):
        status = "Success" if success else "Failed"
        self.logger.info(f"Job {self.job_name} complete with status: {status}")
        self.logger.info(f"Records processed: {records_processed}")

def run_job(args: dict[str, Any], logger):
    raw = get_config(args['config'], logger)
    config = load_pipeline_config(raw).model_dump()

    Run(config, args).execute() 


def get_config(config_file: str, logger):
    try:
        with open(config_file, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        logger.error(f"Unable to open file: {config_file}")
        raise ConfigError(f"Missing config for execution: {config_file}") from None
    except yaml.YAMLError as e:
        raise ConfigError(f"Config file {config_file} is not valid YAML: {e}") from None

def setup_logs(loglevel: str, job_name: str, environment: str):

    # logname = "logs/ingest_engine_logs.log"

    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)

    #handler = logging.FileHandler(logname, mode='a')

    #formatter = JsonFormatter(
    #    "%(asctime)s %(name)s %(levelname)s %(message)s",
    #    datefmt='%Y-%m-%d %H:%M:%S',
    #    static_fields={
    #        "job_name": job_name,
    #        "environment": environment,
    #        "execution_id": str(uuid.uuid4())
    #    }
    #)

    handler = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    handler.setFormatter(formatter)
    logger.addHandler(handler)

    if loglevel:
        match loglevel.lower():
            case "notset":
                logger.setLevel(logging.NOTSET)
            case "debug":
                logger.setLevel(logging.DEBUG)
            case "info":
                logger.setLevel(logging.INFO)
            case "warning":
                logger.setLevel(logging.WARNING)
            case "error":
                logger.setLevel(logging.ERROR)
            case "critical":
                logger.setLevel(logging.CRITICAL)
            case _:
                logger.setLevel(logging.INFO)
    else:
        logger.setLevel(logging.INFO)
    
    return logger


def add_args():
    parser = argparse.ArgumentParser(
        description="A simple data ingestion engine",
        epilog="Thanks for using this program!"
    )

    parser.add_argument("-c", "--config", type=str, required=True, help="Path to config file")
    parser.add_argument('-e', "--environment", choices=["dev", "prod"], default="dev", type=str, required=True, help="Environment the run is targeting")
    parser.add_argument("-s", "--stage", type=str, help="Config stage name")
    parser.add_argument("--dryrun", action=argparse.BooleanOptionalAction, help="Run the pipeline in dry run mode, blocks all writes")

    parser.add_argument("-df", "--dryrunpath", type=str, required=False, help="Dry Run filepath, optional to store dry run outputs in file")
    parser.add_argument("-l", "--loglevel", type=str, help="Level for the logs, default Info")

    args = parser.parse_args()

    return args


if __name__ == "__main__":
    load_dotenv()
    args = add_args()

    args = {
        "config": args.config,
        "stage": args.stage,
        "environment": args.environment.upper(),
        "dry_run": args.dryrun,
        "dry_run_file_path": args.dryrunpath,
        "log_level": args.loglevel
    }
    logger = setup_logs(args['log_level'], args['config'].split("/")[-1][:-5], args['environment'])

    try:
        run_job(args, logger)
    except ConfigError as e:
        # Config problems can never succeed on retry: distinct exit code so
        # Airflow/k8s can treat it differently from a transient failure.
        logger.error(f"Configuration error: {e}")
        sys.exit(2)
    except Exception: # noqa: BLE001 - already logged by the job
        sys.exit(1)