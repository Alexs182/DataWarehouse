"""Typed pipeline config: validated once, up front, with per-stage error messages.
 
Requires pydantic >= 2.5.
"""
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    ValidationError,
    field_validator,
    model_validator,
)

from connectors.base import BaseConnector
from connectors.exceptions import ConfigError
from connectors.file_connector import FileConnector
from connectors.http_connector import HttpConnector
from connectors.mongo_connector import MongoConnector
from connectors.postgres_connector import PostgresConnector

SECRET_SENTINEL = "ENVsecret"
 
# Single source of truth for loadable connectors. Add an entry here AND a
# stage model + Tag below when you add a connector module.
#CONNECTOR_TYPES = ("http", "mongo", "postgres", "file")
CONNECTOR_STAGE_MODELS: dict[str, type[BaseConnector]] = {
    "http": HttpConnector,
    "mongo": MongoConnector,
    "postgres": PostgresConnector,
    "file": FileConnector
}
CONNECTOR_TYPES = tuple(CONNECTOR_STAGE_MODELS)
STAGE_TYPES = ("connector", "transform")
 

class _Strict(BaseModel):
    # extra="forbid": typos ("enpoint") fail loudly instead of silently defaulting
    model_config = ConfigDict(extra="forbid", frozen=True, serialize_by_alias=True)
 
 
class DataSchemaConfig(_Strict):
    active: bool = False

class MongoReadOptionsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")  # catches typos like "projecton"

    query: dict[str, Any] = Field(default_factory=dict)
    projection: dict[str, Any] = Field(default_factory=dict)
    sort: dict[str, Literal[1, -1]] = Field(default_factory=dict)
    limit: int = Field(default=0, ge=0)  # 0 means no limit

    @field_validator("query", "projection", "sort", mode="before")
    @classmethod
    def none_to_empty(cls, value: Any) -> Any:
        return {} if value is None else value 

class PostgresIncrementalReadOptionsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state_key: str = Field(min_length=1)
    column: str = Field(min_length=1)
    param: str = Field(min_length=1)
    initial: str = Field(min_length=1)
    lookback_minutes: int = Field(default=0, ge=0)

class PostgresReadOptionsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str = Field(min_length=1)
    params: dict[str, str] = Field(default_factory=dict)
    incremental: PostgresIncrementalReadOptionsConfig | None = None

    @field_validator("params", mode="before")
    @classmethod
    def none_to_empty(cls, value: Any) -> Any:
        return {} if value is None else value 

class ExecutionOptionsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")  # catches typos like "projecton"

    is_active: bool = False
    reads_watermark: bool = False
    writes_watermark: bool = False
    state_store_connection: str | None = None

 
class _StageBase(_Strict):
    stage_name: str = Field(min_length=1)
    execution_options: ExecutionOptionsConfig = Field(default_factory=ExecutionOptionsConfig)

class HttpConnectorStage(_StageBase):
    stage_type: Literal["connector"]
    connector_type: Literal["http"]
    operation_type: Literal["read"] = "read"  # the http connector only reads
    endpoint: str = Field(pattern=r"^https?://")
    method: Literal["GET"] = "GET"
    params: dict[str, Any] = {}
    secrets: dict[str, str] = {}  # param name -> env var name
    timeout: tuple[float, float] = (5, 30)
    source_shape: dict[str, Any] | None = None
    source_name: str = Field(min_length=1)
    data_schema: DataSchemaConfig = DataSchemaConfig()
 
    @model_validator(mode="after")
    def _secrets_are_mapped(self):
        missing = [
            k for k, v in self.params.items()
            if v == SECRET_SENTINEL and k not in self.secrets
        ]
        if missing:
            raise ValueError(
                f"params {missing} are marked {SECRET_SENTINEL} "
                f"but have no entry under 'secrets'"
            )
        return self

class MongoConnectorStage(_StageBase):
    stage_type: Literal["connector"]
    connector_type: Literal["mongo"]
    operation_type: Literal["read", "write"]
    execution_type: Literal["read", "write"]
    connection: str = Field(min_length=1)

    database: str = Field(min_length=1)
    collection_name: str = Field(min_length=1)

    read_options: MongoReadOptionsConfig = Field(default_factory=MongoReadOptionsConfig)

    data_schema: DataSchemaConfig = DataSchemaConfig()


class PostgresConnectorStage(_StageBase):
    stage_type: Literal["connector"]
    connector_type: Literal["postgres"]
    operation_type: Literal["read", "write"]
    execution_type: Literal["read", "write"]
    connection: str = Field(min_length=1)
    schema_name: str | None = Field(default=None, alias="schema")
    table: str | None = None
    write_mode: str | None = None
    key_columns: str | None = None

    read_options: PostgresReadOptionsConfig = Field(default_factory=PostgresReadOptionsConfig)

    @model_validator(mode="after")
    def check_required_fields(self):
        required = {
            "write": {
                "schema": self.schema_name, 
                "table": self.table, 
                "key_columns": self.key_columns, 
                "write_mode": self.write_mode
            },
            "read": {
                "read_options": self.read_options
            },
        }[self.execution_type]

        if missing := [name for name, value in required.items() if not value]:
            raise ValueError(f"{', '.join(missing)} required when execution_type is '{self.execution_type}'")

        return self


class FileConnectorStage(_StageBase):
    stage_type: Literal["connector"]
    connector_type: Literal["file"]
 
class TransformStage(_StageBase):
    stage_type: Literal["transform"]
    mapper: str | dict[str, Any] | None = None
    # add the keys your transform stage actually requires here
 
 
def _stage_tag(v: Any) -> str | None:
    get = v.get if isinstance(v, dict) else lambda k: getattr(v, k, None)
    if get("stage_type") == "transform":
        return "transform"
    if get("stage_type") == "connector" and get("connector_type") in CONNECTOR_TYPES:
        return f"connector:{get('connector_type')}"
    return None
 
 
Stage = Annotated[
    Annotated[TransformStage, Tag("transform")] | Annotated[HttpConnectorStage, Tag("connector:http")] | Annotated[MongoConnectorStage, Tag("connector:mongo")] | Annotated[PostgresConnectorStage, Tag("connector:postgres")] | Annotated[FileConnectorStage, Tag("connector:file")],
    Discriminator(_stage_tag),
]
 
 
class PipelineConfig(_Strict):
    job_name: str = Field(min_length=1)
    stages: list[Stage] = Field(min_length=1)
 
 
def _precheck(raw: Any) -> None:
    """Human-friendly errors for the mistakes that cause the cryptic failures."""
    if not isinstance(raw, dict):
        raise ConfigError("Config file is empty or is not a YAML mapping.")
    job = raw.get("job_name", "<unnamed job>")
    stages = raw.get("stages")
    if not isinstance(stages, list) or not stages:
        raise ConfigError(f"[{job}] 'stages' must be a non-empty list.")
 
    for i, s in enumerate(stages):
        name = s.get("stage_name", f"#{i}") if isinstance(s, dict) else f"#{i}"
        if not isinstance(s, dict):
            raise ConfigError(f"[{job}] stage {name} must be a mapping.")
        if s.get("stage_type") not in STAGE_TYPES:
            raise ConfigError(
                f"[{job}] stage '{name}': stage_type is "
                f"{s.get('stage_type')!r}, expected one of {', '.join(STAGE_TYPES)}."
            )
        if s["stage_type"] == "connector" and s.get("connector_type") not in CONNECTOR_TYPES:
            raise ConfigError(
                f"[{job}] stage '{name}': connector_type is "
                f"{s.get('connector_type')!r}, expected one of {', '.join(CONNECTOR_TYPES)}."
            )
 
 
def load_pipeline_config(raw: Any) -> PipelineConfig:
    _precheck(raw)
    try:
        return PipelineConfig.model_validate(raw)
    except ValidationError as e:
        lines = []
        for err in e.errors():
            loc = [str(p) for p in err["loc"] if ":" not in str(p) and p != "transform"]
            lines.append(f"  - {'.'.join(loc) or '<root>'}: {err['msg']}")
        raise ConfigError(
            f"[{raw.get('job_name', '<unnamed job>')}] invalid config:\n" + "\n".join(lines)
        ) from None
 