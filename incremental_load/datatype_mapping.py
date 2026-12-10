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


def map_sqlserver_canonical_type(
    column: dict[str, Any],
    *,
    canonical_code: str,
    family_code: str,
) -> dict[str, Any]:
    """Return SQL Server column metadata derived from canonical datatype metadata."""
    mapped = dict(column)
    canonical = canonical_code.strip().upper()
    family = family_code.strip().upper()

    integer_types = {
        "INT8": "SMALLINT",
        "INT16": "SMALLINT",
        "INT24": "INT",
        "INT32": "INT",
        "INT64": "BIGINT",
        "UINT8": "SMALLINT",
        "UINT16": "INT",
        "UINT24": "BIGINT",
        "UINT32": "BIGINT",
        "UINT64": "DECIMAL",
    }
    if family == "EXACT_NUMERIC" and canonical in integer_types:
        mapped["data_type"] = integer_types[canonical]
        if canonical == "UINT64":
            mapped["numeric_precision"] = 20
            mapped["numeric_scale"] = 0
        return mapped

    if family == "EXACT_NUMERIC" or canonical in {
        "DECIMAL",
        "DECIMAL38",
        "NUMERIC",
        "PG_NUMERIC",
    }:
        precision = mapped.get("numeric_precision")
        scale = mapped.get("numeric_scale")
        if isinstance(precision, int) and precision > 38:
            raise ValueError(
                f"Canonical datatype {canonical!r} exceeds SQL Server "
                f"DECIMAL precision: {precision}."
            )
        if isinstance(scale, int) and isinstance(precision, int) and scale > precision:
            raise ValueError(
                f"Canonical datatype {canonical!r} has scale {scale} "
                f"greater than precision {precision}."
            )
        mapped["data_type"] = "DECIMAL"
        return mapped

    character_families = {
        "CHARACTER",
        "CHARACTER_LOB",
        "UNICODE_CHARACTER",
        "UNICODE_CHARACTER_LOB",
    }
    if family in character_families or canonical in {
        "STRING",
        "VARCHAR",
        "NVARCHAR",
        "CHAR",
        "NCHAR",
        "TEXT",
        "CLOB",
        "NCLOB",
        "JSON",
        "JSONB",
    }:
        length = mapped.get("character_maximum_length")
        if family.endswith("_LOB") or canonical in {
            "TEXT",
            "CLOB",
            "NCLOB",
            "JSON",
            "JSONB",
        } or not isinstance(length, int) or length <= 0 or length > 4000:
            mapped["character_maximum_length"] = -1
        mapped["data_type"] = "NVARCHAR"
        return mapped

    if canonical in {"BIT", "BOOLEAN", "BOOL"}:
        mapped["data_type"] = "BIT"
        return mapped
    if canonical in {"DATE"}:
        mapped["data_type"] = "DATE"
        return mapped
    if canonical in {
        "TIME",
        "TIME_NTZ",
        "TIME_WITHOUT_TIME_ZONE",
    }:
        mapped["data_type"] = "TIME"
        return mapped
    if canonical in {
        "TIMESTAMP",
        "DATETIME",
        "DATETIME_NTZ",
        "DATETIME2",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_WITHOUT_TIME_ZONE",
    }:
        mapped["data_type"] = "DATETIME2"
        return mapped
    if canonical in {
        "DATETIME_TZ",
        "TIMESTAMP_TZ",
        "TIMESTAMPTZ",
        "DATETIMEOFFSET",
        "TIMESTAMP_WITH_TIME_ZONE",
    }:
        mapped["data_type"] = "DATETIMEOFFSET"
        return mapped
    if canonical in {"UUID", "GUID", "UNIQUEIDENTIFIER"}:
        mapped["data_type"] = "UNIQUEIDENTIFIER"
        return mapped
    if canonical in {"BINARY", "VARBINARY", "BLOB", "BYTEA"}:
        mapped["data_type"] = "VARBINARY"
        mapped["character_maximum_length"] = -1
        return mapped
    if canonical in {"REAL", "FLOAT32"}:
        mapped["data_type"] = "REAL"
        return mapped
    if canonical in {"FLOAT", "FLOAT64", "DOUBLE", "DOUBLE_PRECISION"}:
        mapped["data_type"] = "FLOAT"
        return mapped

    raise ValueError(
        f"No SQL Server target mapping exists for canonical datatype "
        f"{canonical!r} in family {family!r}."
    )


def map_postgresql_canonical_type(
    column: dict[str, Any],
    *,
    canonical_code: str,
    family_code: str,
) -> dict[str, Any]:
    """Return PostgreSQL column metadata derived from canonical datatype metadata."""
    mapped = dict(column)
    canonical = canonical_code.strip().upper()
    family = family_code.strip().upper()

    integer_types = {
        "INT8": "SMALLINT",
        "INT16": "SMALLINT",
        "INT24": "INTEGER",
        "INT32": "INTEGER",
        "INT64": "BIGINT",
        "UINT8": "SMALLINT",
        "UINT16": "INTEGER",
        "UINT24": "INTEGER",
        "UINT32": "BIGINT",
        "UINT64": "NUMERIC",
    }
    if family == "EXACT_NUMERIC" and canonical in integer_types:
        mapped["data_type"] = integer_types[canonical]
        if canonical == "UINT64":
            mapped["numeric_precision"] = 20
            mapped["numeric_scale"] = 0
        return mapped

    if family == "EXACT_NUMERIC" or canonical in {
        "DECIMAL",
        "DECIMAL38",
        "NUMERIC",
        "PG_NUMERIC",
    }:
        mapped["data_type"] = "NUMERIC"
        return mapped

    character_families = {
        "CHARACTER",
        "CHARACTER_LOB",
        "UNICODE_CHARACTER",
        "UNICODE_CHARACTER_LOB",
    }
    if family in character_families or canonical in {
        "STRING",
        "VARCHAR",
        "NVARCHAR",
        "CHAR",
        "NCHAR",
        "TEXT",
        "CLOB",
        "NCLOB",
        "JSON",
        "JSONB",
    }:
        if family.endswith("_LOB") or canonical in {
            "TEXT",
            "CLOB",
            "NCLOB",
        }:
            mapped["data_type"] = "TEXT"
            mapped["character_maximum_length"] = None
        elif canonical in {"JSON", "JSONB"}:
            mapped["data_type"] = "JSONB"
        elif canonical in {"CHAR", "NCHAR"}:
            mapped["data_type"] = "CHAR"
        else:
            mapped["data_type"] = "VARCHAR"
        return mapped

    if canonical in {"BIT", "BOOLEAN", "BOOL"}:
        mapped["data_type"] = "BOOLEAN"
        return mapped
    if canonical == "DATE":
        mapped["data_type"] = "DATE"
        return mapped
    if canonical in {
        "TIME",
        "TIME_NTZ",
        "TIME_WITHOUT_TIME_ZONE",
    }:
        mapped["data_type"] = "time without time zone"
        return mapped
    if canonical in {"TIME_TZ", "TIMETZ", "TIME_WITH_TIME_ZONE"}:
        mapped["data_type"] = "time with time zone"
        return mapped
    if canonical in {
        "TIMESTAMP",
        "DATETIME",
        "DATETIME_NTZ",
        "DATETIME2",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_WITHOUT_TIME_ZONE",
    }:
        mapped["data_type"] = "timestamp without time zone"
        return mapped
    if canonical in {
        "DATETIME_TZ",
        "TIMESTAMP_TZ",
        "TIMESTAMPTZ",
        "DATETIMEOFFSET",
        "TIMESTAMP_WITH_TIME_ZONE",
    }:
        mapped["data_type"] = "timestamp with time zone"
        return mapped
    if canonical in {"UUID", "GUID", "UNIQUEIDENTIFIER"}:
        mapped["data_type"] = "UUID"
        return mapped
    if canonical in {"BINARY", "VARBINARY", "BLOB", "BYTEA"}:
        mapped["data_type"] = "BYTEA"
        return mapped
    if canonical in {"REAL", "FLOAT32"}:
        mapped["data_type"] = "REAL"
        return mapped
    if canonical in {"FLOAT", "FLOAT64", "DOUBLE", "DOUBLE_PRECISION"}:
        mapped["data_type"] = "DOUBLE PRECISION"
        return mapped

    raise ValueError(
        f"No PostgreSQL target mapping exists for canonical datatype "
        f"{canonical!r} in family {family!r}."
    )
