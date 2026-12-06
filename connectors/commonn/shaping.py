
from typing import List, Dict, Any, Optional, Callable, Union
from dataclasses import dataclass

import pandas as pd

Payload = Union[List[Any], Dict[Any, Any]]

@dataclass(frozen=True)
class ShapeConfig:
    """Per-endpoint description of how the JSON response is laid out."""
    shape: str = "records"                  # records | keyed | columnar | rows | envelope
    record_path: Optional[str] = None       # envelope: dotted path to the list, e.g. "data.items"
    meta: Optional[List[str]] = None        # envelope: parent fields to carry onto each row
    columns: Optional[List[str]] = None     # rows: column names for list-of-lists payloads
    id_col: str = "id"                      # keyed: column name for the dict key
    sep: str = "."                          # separator for flattened nested fields

    @classmethod
    def from_dict(cls, cfg: Optional[Dict[str, Any]]) -> "ShapeConfig":
        return cls(**(cfg or {}))

@staticmethod
def _shape_records(payload: Payload, cfg: ShapeConfig) -> pd.DataFrame:
    if isinstance(payload, dict):
        payload = [payload]
    if not isinstance(payload, list) or not all(isinstance(r, dict) for r in payload):
        raise TypeError("shape 'records' expects a dict or a list of dicts")
    return pd.json_normalize(payload, sep=cfg.sep)

@staticmethod
def _shape_keyed(payload: Payload, cfg: ShapeConfig) -> pd.DataFrame:
    if isinstance(payload, list) and len(payload) == 1:
        payload = payload[0]
    if not isinstance(payload, dict) or not all(isinstance(v, dict) for v in payload.values()):
        raise TypeError("shape 'keyed' expects a dict whose values are all dicts")
    return pd.json_normalize(
        [{cfg.id_col: key, **value} for key, value in payload.items()],
        sep=cfg.sep,
    )

@staticmethod
def _shape_columnar(payload: Payload, cfg: ShapeConfig) -> pd.DataFrame:
    if not isinstance(payload, dict) or not all(isinstance(v, list) for v in payload.values()):
        raise TypeError("shape 'columnar' expects a dict of equal-length lists")
    return pd.DataFrame(payload)

@staticmethod
def _shape_rows(payload: Payload, cfg: ShapeConfig) -> pd.DataFrame:
    if not cfg.columns:
        raise ValueError("shape 'rows' requires 'columns' in the config")
    if not isinstance(payload, list) or not all(isinstance(r, (list, tuple)) for r in payload):
        raise TypeError("shape 'rows' expects a list of lists")
    return pd.DataFrame(payload, columns=cfg.columns)

@staticmethod
def _shape_envelope(payload: Payload, cfg: ShapeConfig) -> pd.DataFrame:
    if not cfg.record_path:
        raise ValueError("shape 'envelope' requires 'record_path' in the config")
    if isinstance(payload, list) and len(payload) == 1:
        payload = payload[0]
    return pd.json_normalize(
        payload,
        record_path=cfg.record_path.split("."),
        meta=cfg.meta,
        sep=cfg.sep,
    )

_HANDLERS: Dict[str, Callable[[Payload, ShapeConfig], pd.DataFrame]] = {
    "records": _shape_records,
    "keyed": _shape_keyed,
    "columnar": _shape_columnar,
    "rows": _shape_rows,
    "envelope": _shape_envelope,
}

def to_dataframe(records: Payload, shape_config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()
    cfg = ShapeConfig.from_dict(shape_config)
    try:
        handler = _HANDLERS[cfg.shape]
    except KeyError:
        raise ValueError(f"Unknown shape '{cfg.shape}'. Expected one of: {sorted(_HANDLERS)}")
    return handler(records, cfg)