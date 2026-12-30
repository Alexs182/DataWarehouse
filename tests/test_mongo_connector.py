# tests/test_mongo_connector.py
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from bson import ObjectId
from pymongo.errors import BulkWriteError

from connectors.exceptions import ConfigError
from connectors.mongo_connector import MongoConnection, MongoConnector, MongoStateStore

MODULE = "connectors.mongo_connector"
URL = "mongodb://localhost:27017"


@pytest.fixture
def logger():
    return MagicMock()


@pytest.fixture
def connection(logger):
    return MongoConnection(logger)


@pytest.fixture
def connector(logger):
    connector = MongoConnector(logger)
    connector.collection = MagicMock()
    return connector


@pytest.fixture
def config():
    return {
        "connection": "MONGO_URL",
        "environment": "TEST",
        "database": "test_db",
        "collection_name": "test_collection",
        "execution_type": "write",
    }


@pytest.fixture
def df():
    return pd.DataFrame([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])


@pytest.fixture
def mongo_connection():
    """Replace MongoConnection, for code that creates its own."""
    with patch(f"{MODULE}.MongoConnection") as cls:
        conn = cls.return_value
        conn.client, conn.collection = MagicMock(), MagicMock()
        conn.connect.return_value = (conn.client, conn.collection)
        yield conn


@pytest.fixture
def mongo_client():
    with (
        patch(f"{MODULE}.require_env", return_value=URL),
        patch(f"{MODULE}.pymongo.MongoClient") as cls,
    ):
        cls.return_value.list_database_names.return_value = ["test_db-test"]
        yield cls


# ---------- MongoConnection ----------

def test_connect_success(connection, config, mongo_client):
    client, collection = connection.connect(config)

    mongo_client.assert_called_once_with(URL, serverSelectionTimeoutMS=30000)
    client.admin.command.assert_called_once_with("ping")
    client.__getitem__.assert_called_once_with("test_db-test")
    connection.db.__getitem__.assert_called_once_with("test_collection")
    assert collection is connection.db.__getitem__.return_value


def test_connect_empty_url_raises(connection, config):
    with (
        patch(f"{MODULE}.require_env", return_value=""),
        pytest.raises(ConfigError, match="MONGO_URL not found"),
    ):
        connection.connect(config)


def test_ping_failure_logs_and_reraises(connection, config, mongo_client):
    mongo_client.return_value.admin.command.side_effect = ConnectionError("boom")

    with pytest.raises(ConnectionError):
        connection.connect(config)

    connection.logger.error.assert_called_once_with("Could not establish connection to server.")


def test_missing_database_raises(connection, config, mongo_client):
    mongo_client.return_value.list_database_names.return_value = ["admin"]

    with pytest.raises(ValueError, match="not found"):
        connection.connect(config)


def test_disconnect_closes_client(connection):
    client = MagicMock()
    connection.disconnect(client)
    client.close.assert_called_once()


def test_disconnect_without_client_does_nothing(connection):
    connection.disconnect(None)
    connection.logger.info.assert_not_called()


# ---------- write ----------

def test_write_empty_dataframe_returns_zero(connector):
    assert connector.write(pd.DataFrame()) == 0
    connector.collection.insert_many.assert_not_called()


def test_write_inserts_records(connector, df):
    assert connector.write(df) == 2
    connector.collection.insert_many.assert_called_once_with(df.to_dict("records"))


def test_write_failure_logs_and_reraises(connector, df):
    connector.collection.insert_many.side_effect = BulkWriteError({"writeErrors": []})

    with pytest.raises(BulkWriteError):
        connector.write(df)

    connector.logger.error.assert_called_once()


# ---------- read ----------

def test_read_defaults(connector):
    connector.collection.find.return_value = [{"id": 1}]

    result = connector.read({})

    connector.collection.find.assert_called_once_with({}, {"_id": 0}, limit=0)
    assert result.to_dict("records") == [{"id": 1}]


def test_read_applies_options(connector):
    oid = "0123456789abcdef01234567"
    cursor = connector.collection.find.return_value
    cursor.sort.return_value = [{"id": 1}]

    connector.read({"read_options": {
        "query": {"ref": {"$oid": oid}},
        "projection": {"_id": 1},
        "limit": 10,
        "sort": {"id": -1},
    }})

    connector.collection.find.assert_called_once_with(
        {"ref": ObjectId(oid)}, {"_id": 1}, limit=10
    )
    cursor.sort.assert_called_once_with([("id", -1)])


def test_read_since_filters_with_overlap(connector):
    connector.collection.find.return_value = []
    since = datetime(2026, 1, 1, 12, tzinfo=UTC)

    connector.read({"since": since, "read_options": {"query": {"type": "a"}}})

    query = connector.collection.find.call_args.args[0]
    start = since - timedelta(minutes=5)
    assert query == {"$and": [{"type": "a"}, {"event_ingested_timestamp": {"$gte": start}}]}


# ---------- run ----------

def test_run_write(connector, config, df, mongo_connection):
    with patch.object(connector, "write", return_value=2) as write:
        result = connector.run(config, df)

    write.assert_called_once_with(dataframe=df)
    mongo_connection.disconnect.assert_called_once_with(mongo_connection.client)
    assert result is df


def test_run_read(connector, config, df, mongo_connection):
    config["execution_type"] = "read"

    with patch.object(connector, "read", return_value=df) as read:
        result = connector.run(config, pd.DataFrame())

    read.assert_called_once_with(config)
    assert result is df


def test_run_unknown_execution_type_raises(connector, config, df, mongo_connection):
    config["execution_type"] = "delete"

    with pytest.raises(ConfigError, match="Unknown execution_type"):
        connector.run(config, df)

    mongo_connection.disconnect.assert_called_once()


def test_run_disconnects_when_write_fails(connector, config, df, mongo_connection):
    with (
        patch.object(connector, "write", side_effect=RuntimeError("boom")),
        pytest.raises(RuntimeError, match="boom"),
    ):
        connector.run(config, df)

    mongo_connection.disconnect.assert_called_once()


# ---------- MongoStateStore ----------

@pytest.fixture
def store(logger):
    return MongoStateStore(logger)


@pytest.fixture
def state_config():
    return {
        "environment": "test",
        "execution_options": {"state_store_connection": "STATE_URL"},
    }


@pytest.mark.parametrize(
    ("doc", "expected"),
    [(None, None), ({"watermark": 42}, 42)],
    ids=["first_run", "existing"],
)
def test_load(store, state_config, mongo_connection, doc, expected):
    mongo_connection.collection.find_one.return_value = doc

    assert store.load("job", state_config) == expected

    mongo_connection.connect.assert_called_once_with(config={
        "connection": "STATE_URL",
        "environment": "test",
        "database": "datawarehouse",
        "collection_name": "state_store",
    })
    mongo_connection.collection.find_one.assert_called_once_with({"_id": "job"})
    mongo_connection.disconnect.assert_called_once()


def test_save_never_moves_watermark_backwards(store, state_config, mongo_connection):
    store.save("job", 42, state_config)

    mongo_connection.collection.update_one.assert_called_once_with(
        {"_id": "job"}, {"$max": {"watermark": 42}}, upsert=True
    )
    mongo_connection.disconnect.assert_called_once()