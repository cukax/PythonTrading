from typing import Any
from fastavro import schemaless_reader
import io

async def process_message(raw: bytes, schema) -> Any:
    # Decode Avro bytes using fastavro.schemaless_reader
    buf = io.BytesIO(raw)
    try:
        value = schemaless_reader(buf, schema)
    except Exception:
        raise
    return value
