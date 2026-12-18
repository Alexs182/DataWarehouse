
import os
from typing import Dict, Any

import pymongo
from pymongo.errors import BulkWriteError
import pandas as pd

from connectors.base import BaseConnector
from connectors.commonn.config import require_env

class MongoConnector(BaseConnector):
    def __init__(self, logger):
        self.logger = logger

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

    def connect(self, config: Dict[str, Any]) -> None:
        connection = config.get("connection", "")
        self.server_url = require_env(connection)
        if not self.server_url:
            self.logger.error(f"Connection {connection} not found in environment variables, check .env file and config.")
            raise Exception("MongoDB connection url not found.")

        self.client = pymongo.MongoClient(self.server_url, serverSelectionTimeoutMS=30000)
        self.check_server()

        database = config.get("database", "")
        self.check_database(database)

        self.db = self.client[database]
        self.collection = self.db[config.get("collection_name", "")]


    def disconnect(self):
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

    def run(self, config: Dict[str, Any], dataframe: pd.DataFrame) -> pd.DataFrame:

        self.connect(config=config)

        try:
            match config.get('execution_type'):
                case "write":
                    record_count = self.write(dataframe=dataframe)
                    self.logger.info(f"Records insterted to Mongo: {record_count}")
        finally:
            self.disconnect()

        return dataframe
            
        