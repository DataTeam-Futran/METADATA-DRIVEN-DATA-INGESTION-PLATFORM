from __future__ import annotations

import argparse
import subprocess
import sys

from app.runtime import incremental_full_load_cli
from incremental_load.config import IncrementalLoadConfig, tenant_scope_defaults
from incremental_load.connections import DynamicConnections
from incremental_load.dependencies import (
    add_required_parents,
    discover_parent_map,
)
from incremental_load.logging_config import configure_logging
from incremental_load.metadata import MetadataDiscovery


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Metadata-driven PostgreSQL to SQL Server incremental append loader"
    )
    parser.add_argument("--source-connection-id", type=int)
    parser.add_argument("--target-connection-id", type=int)
    parser.add_argument("--source-schema")
    parser.add_argument("--target-schema")
    parser.add_argument("--tenant-id", type=int)
    parser.add_argument("--project-id", type=int)
    parser.add_argument("--environment-id", type=int)
    parser.add_argument("--tables", nargs="+")
    parser.add_argument("--table-columns", action="append")
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--execute", action="store_true")
    return parser


def prompt(label: str) -> str:
    return input(f"{label}: ").strip()


def main() -> int:
    configure_logging()
    args = build_parser().parse_args()
    tenant_id = args.tenant_id or tenant_scope_defaults()[0]
    project_id = args.project_id or tenant_scope_defaults()[1]
    environment_id = args.environment_id or tenant_scope_defaults()[2]

    source_id = args.source_connection_id or int(prompt("Source connection ID"))
    target_id = args.target_connection_id or int(prompt("Target connection ID"))
    source_schema = args.source_schema or prompt("Source schema")
    target_schema = args.target_schema or prompt("Target schema")

    config = IncrementalLoadConfig(
        source_connection_id=source_id,
        target_connection_id=target_id,
        source_schema=source_schema,
        target_schema=target_schema,
        tenant_id=tenant_id,
        project_id=project_id,
        environment_id=environment_id,
        batch_size=args.batch_size,
        max_workers=args.max_workers,
    )

    connections = DynamicConnections(
        config.source_connection_id,
        config.target_connection_id,
    )
    source_ok, target_ok = connections.test()
    print(f"Source connection: {'OK' if source_ok else 'FAILED'}")
    print(f"Target connection: {'OK' if target_ok else 'FAILED'}")
    if not source_ok or not target_ok:
        return 1

    source = connections.resolve_source()
    target = connections.resolve_target()
    source.connect()
    target.connect()
    try:
        discovery = MetadataDiscovery(source, target)
        discovered = discovery.tables(config.source_schema)
        print("Discovered tables:")
        for index, table in enumerate(discovered, start=1):
            print(f"{index}. {table}")
        if not discovered:
            print("No source tables discovered.")
            return 1

        if args.tables:
            requested = args.tables
            if len(requested) == 1 and requested[0].casefold() in {"all", "a"}:
                selected = list(discovered)
            else:
                selected = [
                    discovered[int(value) - 1] if value.isdigit() else value
                    for value in requested
                ]
        else:
            scope = prompt("Load ALL tables or selected tables (A/S)").casefold()
            if scope in {"a", "all"}:
                selected = list(discovered)
            else:
                answer = prompt("Table numbers or names, comma separated")
                selected = []
                for value in (item.strip() for item in answer.split(",")):
                    selected.append(
                        discovered[int(value) - 1] if value.isdigit() else value
                    )

        parent_map = discover_parent_map(
            source,
            config.source_schema,
            config.batch_size,
        )
        selected = add_required_parents(
            selected,
            parent_map,
            interactive=not args.execute,
        )

        print("\nSelected tables:")
        for table in selected:
            columns = discovery.source_columns(config.source_schema, table)
            keys = discovery.primary_keys(config.source_schema, table)
            print(f"- {table}: columns={len(columns)}, primary_keys={keys}")

        print("\nPrepared for metadata onboarding.")
        if not args.execute:
            answer = prompt("Confirm execution (Y/N)").casefold()
            if answer not in {"y", "yes"}:
                print("Execution declined.")
                return 0
        command = [
            sys.executable,
            "-m",
            "app.runtime.incrementalload_selected_column_cli",
            "--source-connection-id", str(source_id),
            "--target-connection-id", str(target_id),
            "--source-schema", source_schema,
            "--target-schema", target_schema,
            "--tenant-id", str(tenant_id),
            "--project-id", str(project_id),
            "--environment-id", str(environment_id),
            "--batch-size", str(config.batch_size),
            "--max-workers", str(config.max_workers),
            "--execute",
        ]
        command.extend(["--tables", *selected])
        return subprocess.run(command, check=False).returncode
    finally:
        target.close()
        source.close()


if __name__ == "__main__":
    raise SystemExit(main())
