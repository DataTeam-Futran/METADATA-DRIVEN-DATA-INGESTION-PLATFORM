from __future__ import annotations

from typing import Any

from .exceptions import SchemaValidationError

WATERMARK_COLUMN = "Last_Modified_Date"
WATERMARK_DEFAULT = "CURRENT_TIMESTAMP"


def ensure_watermark(columns: list[dict[str, Any]]) -> list[dict[str, Any]]:
    selected = [dict(column) for column in columns]
    names = {str(column["column_name"]).casefold() for column in selected}
    if WATERMARK_COLUMN.casefold() not in names:
        selected.append({
            "column_name": WATERMARK_COLUMN,
            "data_type": "datetime2",
            "is_nullable": False,
            "column_default": WATERMARK_DEFAULT,
            "ordinal_no": 2147483647,
        })
    for column in selected:
        if str(column["column_name"]).casefold() == WATERMARK_COLUMN.casefold():
            column["column_name"] = WATERMARK_COLUMN
            column["data_type"] = "datetime2"
            column["is_nullable"] = False
            column["column_default"] = WATERMARK_DEFAULT
    return sorted(
        selected,
        key=lambda column: (
            str(column["column_name"]).casefold() == WATERMARK_COLUMN.casefold(),
            int(column.get("ordinal_no", column.get("ordinal_position", 0) or 0)),
        ),
    )


def validate_watermark_last(target_columns: list[dict[str, Any]]) -> None:
    if not target_columns:
        raise SchemaValidationError("Target table has no discovered columns.")
    ordered = sorted(
        target_columns,
        key=lambda column: int(
            column.get("ordinal_no", column.get("ordinal_position", 0) or 0)
        ),
    )
    if str(ordered[-1].get("column_name", "")).casefold() != WATERMARK_COLUMN.casefold():
        raise SchemaValidationError(
            f"{WATERMARK_COLUMN} must be the final target column."
        )
