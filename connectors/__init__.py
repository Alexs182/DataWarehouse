from connectors.base import BaseConnector
from connectors.exceptions import ConfigError
from connectors.file_connector import FileConnector
from connectors.http_connector import HttpConnector
from connectors.mongo_connector import MongoConnector, MongoStateStore
from connectors.postgres_connector import PostgresConnector

# Keys are the `connector_type` values used in the YAML configs.
CONNECTORS: dict[str, type[BaseConnector]] = {
    "http": HttpConnector,
    "mongo": MongoConnector,
    "postgres": PostgresConnector,
    "file": FileConnector,
}

STATE_STORES = {
    "statestore": MongoStateStore,
}


def get_connector(connector_type: str) -> type[BaseConnector]:
    try:
        return CONNECTORS[connector_type]
    except KeyError:
        raise ConfigError(
            f"Unknown connector_type {connector_type!r}. "
            f"Expected one of: {', '.join(CONNECTORS)}"
        ) from None

def get_state_store(store_type: str):
    try:
        return STATE_STORES[store_type]
    except KeyError:
        raise ConfigError(
            f"Unknown connector_type {store_type!r}. "
            f"Expected one of: {', '.join(STATE_STORES)}"
        ) from None