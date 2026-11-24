from __future__ import annotations

from app.services.connection_service import ConnectionService


class MetadataDiscovery:
    def __init__(self, source_connector, target_connector) -> None:
        self.source_connector = source_connector
        self.target_connector = target_connector

    def tables(self, source_schema: str) -> list[str]:
        return self.source_connector.list_tables(source_schema)

    def source_columns(self, schema: str, table: str) -> list[dict]:
        return self.source_connector.list_columns(schema, table)

    def target_columns(self, schema: str, table: str) -> list[dict]:
        return self.target_connector.list_columns(schema, table)

    def primary_keys(self, schema: str, table: str) -> list[str]:
        return self.source_connector.primary_key_columns(schema, table)

    @staticmethod
    def validate_connection_metadata(source_id: int, target_id: int) -> None:
        service = ConnectionService()
        source = service.get_connection_metadata(source_id)
        target = service.get_connection_metadata(target_id)
        if not source.credential_id or not target.credential_id:
            raise ValueError("Both connections must reference a credential.")
