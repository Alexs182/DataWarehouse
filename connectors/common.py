
import os
import json
import datetime
import importlib
from typing import List, Dict, Any, Optional, Callable, Union
from dataclasses import dataclass

import pandas as pd

from transforms.schema_transform import Transform

class Common():
    def __init__(self):
        self.mapper = None

    
    def get_schema(
            self,
            logger,
            schema_type: str,
            pipeline_name: str,
            records: List[Dict[str, Any]] | pd.DataFrame
        ):

        Transform(
            logger=logger
        ).run(  
            data=records,
            schema_type=schema_type,
            pipeline_name=pipeline_name
        )

    @staticmethod
    def apply_metadata(
            records: pd.DataFrame, 
            source_name: str, 
            source_path: str
        ) -> pd.DataFrame:

        ingest_time = datetime.datetime.now(datetime.timezone.utc)
        
        records['_ingestion_date'] = ingest_time.strftime("%Y-%m-%d")
        records['_ingestion_timestamp'] = ingest_time.isoformat()
        records['_source_name'] = source_name
        records['_source_path'] = source_path
        records['_raw_json'] = ""

        return records
                
