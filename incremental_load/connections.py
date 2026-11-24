from __future__ import annotations

from app.connectors.base import BaseConnector
from app.runtime.connection_resolver import RuntimeConnectionResolver
from .exceptions import ConnectionValidationError


class DynamicConnections:
    """Resolves source and target connectors exclusively from metadata."""

    def __init__(self, source_connection_id: int, target_connection_id: int) -> None:
        self.source_connection_id = source_connection_id
        self.target_connection_id = target_connection_id
        self.resolver = RuntimeConnectionResolver()

    def resolve_source(self) -> BaseConnector:
        if self.source_connection_id <= 0:
            raise ConnectionValidationError("Invalid source connection ID.")
        return self.resolver.resolve(self.source_connection_id)

    def resolve_target(self) -> BaseConnector:
        if self.target_connection_id <= 0:
            raise ConnectionValidationError("Invalid target connection ID.")
        return self.resolver.resolve(self.target_connection_id)

    def test(self) -> tuple[bool, bool]:
        source = self.resolve_source()
        target = self.resolve_target()
        try:
            source_ok = source.test_connection()
            target_ok = target.test_connection()
            if not source_ok or not target_ok:
                raise ConnectionValidationError(
                    f"Connection test failed: source={source_ok}, target={target_ok}"
                )
            return source_ok, target_ok
        finally:
            source.close()
            target.close()
