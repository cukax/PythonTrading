import os
import json
from functools import lru_cache
from typing import Any, Dict
from fastavro import parse_schema

class AvroSchemaError(Exception):
    """Raised when an Avro schema cannot be loaded or parsed."""
    pass

@lru_cache(maxsize=16)
def load_avro_schema(path: str) -> Dict[str, Any]:
    """Load and parse an Avro schema from a .avsc JSON file.

    Caches parsed schemas to avoid repeated work.
    Raises FileNotFoundError if path not found, AvroSchemaError for invalid JSON or schema.
    """
    if not os.path.isfile(path):
        raise FileNotFoundError(f"Avro schema file not found: {path}")

    try:
        with open(path, 'r', encoding='utf-8') as f:
            schema_json = json.load(f)
    except json.JSONDecodeError as e:
        raise AvroSchemaError(f"Invalid JSON in schema file {path}: {e}") from e

    try:
        parsed = parse_schema(schema_json)
    except Exception as e:
        raise AvroSchemaError(f"Failed to parse Avro schema from {path}: {e}") from e

    return parsed
