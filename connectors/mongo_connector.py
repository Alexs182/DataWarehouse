
from datetime import timedelta
from typing import Any

import pandas as pd
import pymongo
from bson import json_util
from pymongo.errors import BulkWriteError

from connectors.base import BaseConnector
from connectors.common.config import require_env
from connectors.exceptions import ConfigError


class MongoConnection:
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

    def connect(self, config: dict[str, Any]):
        connection = config.get("connection", "")
        self.server_url = require_env(connection, config.get("environment"))
        if not self.server_url:
            msg = f"Connection {connection} not found in environment variables, check .env file and config."
            raise ConfigError(msg)

        self.client = pymongo.MongoClient(self.server_url, serverSelectionTimeoutMS=30000)
        self.check_server()

        database = f'{config.get("database", "")}-{config.get("environment").lower()}'
        self.check_database(database)

        self.db = self.client[database]
        self.collection = self.db[config.get("collection_name", "")]

        return self.client, self.collection

    def disconnect(self, client):
        if client is not None:
            client.close()
            self.logger.info("Mongo Connection closed.")

class MongoConnector(BaseConnector):
    def __init__(self, logger):
        self.logger = logger
        self.client = None
        self.collection = None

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

    def read(self, config: dict[str, Any]) -> pd.DataFrame:
        options = config.get("read_options") or {}
        
        # Round trip so {"$date": ...} and {"$oid": ...} become real BSON types
        query = json_util.loads(json_util.dumps(options.get("query") or {}))

        # Drop _id by default; the config can override with _id: 1
        projection = {"_id": 0, **(options.get("projection") or {})}

        if since := config.get("since"):
            start = since - timedelta(minutes=5)  # overlap for late arrivals
            query = {"$and": [query, {"event_ingested_timestamp": {"$gte": start}}]}

        cursor = self.collection.find(query, projection, limit=options.get("limit", 0))

        if sort := options.get("sort"):
            cursor = cursor.sort(list(sort.items()))

        return pd.DataFrame(list(cursor))


    def run(self, config: dict[str, Any], dataframe: pd.DataFrame) -> pd.DataFrame:

        try:
            conn = MongoConnection(logger=self.logger)
            self.client, self.collection = conn.connect(config=config)

            match config.get('execution_type'):
                case "write":
                    record_count = self.write(dataframe=dataframe)
                    self.logger.info(f"Records insterted to Mongo: {record_count}")
                case "read":
                    dataframe = self.read(config)
                    self.logger.info(f"Records read from Mongo: {len(dataframe)}")
                case other:
                    raise ConfigError(f"Unknown execution_type: {other}")
        finally:
            conn.disconnect(self.client)

        return dataframe
            
class MongoStateStore:
    def __init__(self, logger):
        self.logger = logger
        self.client = None
        self.collection = None  # a collection with no TTL index

    def load(self, pipeline: str, config: dict[str, Any]):
        self.connect(config)
        doc = self.collection.find_one({"_id": pipeline})
        self.conn.disconnect(self.client)
        return doc["watermark"] if doc else None

    def save(self, pipeline: str, watermark, config: dict[str, Any]) -> None:
        self.connect(config)
        self.collection.update_one(
            {"_id": pipeline},
            {"$max": {"watermark": watermark}},  # never moves backwards
            upsert=True,
        )
        self.conn.disconnect(self.client)

    def connect(self, config: dict[str, Any]):
        execution_options = config.get('execution_options')
        config = {
            "connection": execution_options.get("state_store_connection"),
            "environment": config.get('environment'),
            "database": "datawarehouse",
            "collection_name": "state_store"
        }
        self.conn = MongoConnection(logger=self.logger)
        self.client, self.collection = self.conn.connect(config=config)

