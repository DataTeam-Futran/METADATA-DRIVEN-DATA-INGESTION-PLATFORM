from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class IncrementalLoadConfig:
    source_connection_id: int
    target_connection_id: int
    source_schema: str
    target_schema: str
    tenant_id: int
    project_id: int
    environment_id: int
    batch_size: int = 1000
    max_workers: int = 4

    def __post_init__(self) -> None:
        for name in (
            "source_connection_id",
            "target_connection_id",
            "tenant_id",
            "project_id",
            "environment_id",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be greater than zero.")
        if not self.source_schema.strip() or not self.target_schema.strip():
            raise ValueError("source_schema and target_schema are required.")
        if self.batch_size <= 0:
            raise ValueError("batch_size must be greater than zero.")


def tenant_scope_defaults() -> tuple[int, int, int]:
    """Read tenant scope from environment only; no connection IDs are stored here."""
    return (
        int(os.getenv("MDIP_TENANT_ID", "45")),
        int(os.getenv("MDIP_PROJECT_ID", "45")),
        int(os.getenv("MDIP_ENVIRONMENT_ID", "45")),
    )
