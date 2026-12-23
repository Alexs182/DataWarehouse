
from typing import Any

import pandas as pd
import pymongo
from pymongo.errors import BulkWriteError

from connectors.base import BaseConnector
from connectors.commonn.config import require_env
from connectors.exceptions import ConfigError


class MongoConnector(BaseConnector):
    def __init__(self, logger):
        self.logger = logger
        self.client = None

    def check_server(self) -> None:
        try:
            self.client.admin.command("ping")
        except Exception:
            self.logger.error("Could not establish connection to server.")
            raise

    def check_database(self, database: str) -> None:
        if database not in self.client.list_database_names():
            self.logger.error(f"Database '{database}' not found on server.")
            raise ValueError(f"Database '{database}' not found.")

    def connect(self, config: dict[str, Any]) -> None:
        connection = config.get("connection", "")
        self.server_url = require_env(connection)
        if not self.server_url:
            msg = f"Connection {connection} not found in environment variables, check .env file and config."
            raise ConfigError(msg)

        self.client = pymongo.MongoClient(self.server_url, serverSelectionTimeoutMS=30000)
        self.check_server()

        database = config.get("database", "")
        self.check_database(database)

        self.db = self.client[database]
        self.collection = self.db[config.get("collection_name", "")]


    def disconnect(self):
        if self.client is not None:
            self.client.close()
            self.logger.info("Mongo Connection closed.")

    def write(self, dataframe: pd.DataFrame) -> int:
        recordCount = len(dataframe.index)
        if recordCount < 1:
            self.logger.info("No records to insert!")
            return recordCount

        try:
            self.collection.insert_many(dataframe.to_dict('records'))
        except BulkWriteError as e:
            self.logger.error(f"Failed to insert records to mongo: {e}")
            raise

        return recordCount

    def run(self, config: dict[str, Any], dataframe: pd.DataFrame) -> pd.DataFrame:

        try:
            self.connect(config=config)

            match config.get('execution_type'):
                case "write":
                    record_count = self.write(dataframe=dataframe)
                    self.logger.info(f"Records insterted to Mongo: {record_count}")
        finally:
            self.disconnect()

        return dataframe
            
        