import importlib

import pandas as pd


def load_mapper(name: str, logger):
    try:
        module = importlib.import_module(f"transforms.mappers.{name}")
    except ModuleNotFoundError:
        logger.warning(f"No mapping module found for {name}")
        raise
    logger.info(f"Loaded Mapper {name}")
    return module.Mapper()

def map_data(mapper, records, logger):
    if mapper is None or len(records) == 0:   # works for list and DataFrame
        logger.warning("Mapping skipped: no mapper or no records")
        return pd.DataFrame()
    return mapper.map(records)