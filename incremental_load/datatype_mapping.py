from __future__ import annotations

from typing import Any

CANONICAL_MAP = {
    "smallint": "SMALLINT",
    "integer": "INT",
    "int": "INT",
    "int4": "INT",
    "bigint": "BIGINT",
    "int8": "BIGINT",
    "varchar": "VARCHAR",
    "character varying": "VARCHAR",
    "text": "NVARCHAR(MAX)",
    "numeric": "DECIMAL",
    "decimal": "DECIMAL",
    "boolean": "BIT",
    "bool": "BIT",
    "date": "DATE",
    "timestamp": "DATETIME2",
    "timestamp without time zone": "DATETIME2",
    "timestamp with time zone": "DATETIMEOFFSET",
    "uuid": "UNIQUEIDENTIFIER",
    "json": "NVARCHAR(MAX)",
    "jsonb": "NVARCHAR(MAX)",
}


def map_sqlserver_type(column: dict[str, Any]) -> str:
    source_type = str(column.get("data_type", "")).strip().casefold()
    target_type = CANONICAL_MAP.get(source_type)
    if target_type is None:
        raise ValueError(f"Unsupported source datatype: {source_type or 'unknown'}")
    if target_type == "VARCHAR":
        length = column.get("character_maximum_length")
        return f"VARCHAR({length})" if isinstance(length, int) and length > 0 else "VARCHAR(MAX)"
    if target_type == "DECIMAL":
        precision = column.get("numeric_precision")
        scale = column.get("numeric_scale")
        if isinstance(precision, int) and isinstance(scale, int):
            return f"DECIMAL({precision},{scale})"
        return "DECIMAL(38,10)"
    if source_type in {
        "timestamp",
        "timestamp without time zone",
        "timestamp with time zone",
    }:
        precision = column.get("datetime_precision")
        if isinstance(precision, int) and 0 <= precision <= 7:
            return f"DATETIME2({precision})"
    return target_type
