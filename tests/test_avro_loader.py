import json
import pytest
from app.avro_loader import load_avro_schema, AvroSchemaError

def test_load_schema_from_tmp_path(tmp_path):
    schema = {"type": "record", "name": "TestRecord", "fields": [{"name": "id", "type": "int"}, {"name": "name", "type": "string"}]}
    p = tmp_path / "schema.avsc"
    p.write_text(json.dumps(schema))

    parsed = load_avro_schema(str(p))
    assert isinstance(parsed, dict)
    assert parsed.get('name') == 'TestRecord'


def test_load_schema_missing_file():
    with pytest.raises(FileNotFoundError):
        load_avro_schema('nonexistent.avsc')


def test_load_schema_invalid_json(tmp_path):
    p = tmp_path / 'bad.avsc'
    p.write_text('{ not valid json')
    with pytest.raises(AvroSchemaError):
        load_avro_schema(str(p))
