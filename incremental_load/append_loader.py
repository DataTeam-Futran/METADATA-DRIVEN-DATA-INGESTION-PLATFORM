from __future__ import annotations

from app.runtime.incremental_append_executor import IncrementalAppendExecutor
from app.runtime.models import RuntimeIncrementalConfig


class AppendLoader:
    def __init__(self, batch_size: int = 1000) -> None:
        self.executor = IncrementalAppendExecutor(batch_size=batch_size)

    def execute(
        self,
        *,
        source_connector,
        target_connector,
        source_schema: str,
        target_schema: str,
        table_name: str,
        column_mappings: list[tuple[str, str]],
        watermark_column: str,
        incremental_config: RuntimeIncrementalConfig,
        tenant_id: int,
    ) -> dict:
        return self.executor.execute_table(
            source_connector=source_connector,
            target_connector=target_connector,
            source_schema=source_schema,
            target_schema=target_schema,
            source_table=table_name,
            target_table=table_name,
            column_mappings=column_mappings,
            watermark_column=watermark_column,
            version_column=watermark_column,
            incremental_config=incremental_config,
            tenant_id=tenant_id,
        )
