
import json
from datetime import timedelta
from typing import Any

import pandas as pd
import sqlalchemy as sa
from bson import ObjectId
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import BaseConnector
from connectors.common.config import require_env
from connectors.exceptions import ConfigError
from connectors.mongo_connector import MongoStateStore


class PostgresConnector(BaseConnector):

    def __init__(self, logger):
        self.logger = logger

    def check_server(self):
        try:
            with self.engine.connect() as conn:
                conn.execute(sa.text("SELECT 1"))
        except SQLAlchemyError as e:
            self.logger.error(f"Postgres connection check failed: {e}")
            raise
        self.logger.info("Postgres connection check passed.")

    def connect(self, config: dict[str, Any]):
        connection = config.get("connection", "")
        self.server_url = require_env(connection, config.get("environment"))
        if not self.server_url:
            msg = f"Connection: {connection} not found in environment variables, check .env file and config."
            raise ConfigError(msg)

        self.engine = sa.create_engine(self.server_url, pool_pre_ping=True)
        self.check_server()

    def disconnect(self) -> None:
        self.engine.dispose()
        self.logger.info("Postgres Connection closed.")

    def write(self, config: dict[str, Any], dataframe: pd.DataFrame) -> int:

        schema = config.get('schema')
        table = config.get('table')
        key_columns = config.get('key_columns')

        if dataframe.empty:
            self.logger.info("No records to write")
            return 0

        frame = dataframe.astype(object).where(dataframe.notna(), None)
        records = [
            {column: self._clean(value) for column, value in row.items()}
            for row in frame.to_dict("records")
        ]

        try:
            target = sa.Table(table, sa.MetaData(), schema=schema, autoload_with=self.engine)

            if unknown := set(dataframe.columns) - set(target.columns.keys()):
                raise ConfigError(f"Columns missing from {schema}.{table}: {unknown}")

            statement = insert(target).on_conflict_do_nothing(index_elements=key_columns)

            with self.engine.begin() as connection:  # commits, or rolls back on error
                connection.execute(statement, records)
        except SQLAlchemyError as e:
            self.logger.error(f"Postgres write error: {e}")
            raise

        return len(records)  # rows sent, including any skipped as duplicates

    def read(self, config: dict[str, Any]) -> pd.DataFrame:
        read_options = config.get('read_options') or {}
        query = read_options.get('query')
        params = dict(read_options.get('params') or {})  # copy, don't mutate config
        incremental = read_options.get('incremental')
        self._pending = None

        if not query or not query.strip():
            raise ConfigError("A query is required for a Postgres read")

        if incremental:
            self.state = MongoStateStore(logger=self.logger)
            since = self.state.load(pipeline=incremental.get('state_key'), config=config )
            if since is None:
                since = incremental.get('initial')
            elif incremental.get('lookback_minutes'):
                since -= timedelta(minutes=incremental.get('lookback_minutes'))
            params[incremental['param']] = since

        try:
            with self.engine.connect().execution_options(postgresql_readonly=True) as connection:
                dataframe = pd.read_sql_query(sa.text(query), connection, params=params)
        except SQLAlchemyError:
            self.logger.exception("Postgres read error")
            raise

        return dataframe

    @staticmethod
    def _clean(value):
        if isinstance(value, ObjectId):
            return str(value)
        if isinstance(value, (dict, list)):
            return json.loads(json.dumps(value, default=str))
        return value
            
    def run(self, config: dict[str, Any], dataframe: pd.DataFrame) -> pd.DataFrame:
        try:
            self.connect(config=config)

            match config.get('execution_type'):
                case "write":
                    record_count = self.write(config=config, dataframe=dataframe)
                    self.logger.info(f"Records inserted to Postgres: {record_count}")
                case "read":
                    dataframe = self.read(config=config)
                    self.logger.info(f"Records read from Postgres: {len(dataframe)}")
                case other:
                    raise ConfigError(f"Unknown execution_type: {other}")
        finally:
            self.disconnect()

        return dataframe       
    
