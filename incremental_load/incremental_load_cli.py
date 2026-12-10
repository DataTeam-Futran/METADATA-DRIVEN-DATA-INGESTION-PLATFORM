"""Metadata-driven incremental UPSERT CLI for selected tables."""
from __future__ import annotations

import logging
import os
import sys
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from time import perf_counter
from typing import Any

if __package__ in (None, ""):
    project_root = str(Path(__file__).resolve().parents[1])
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

from app.runtime import incremental_full_load_cli as incremental_cli
from app.runtime.incremental_append_executor import IncrementalAppendExecutor
from app.runtime.multi_table_full_load_executor import MultiTableFullLoadExecutor
from app.db.metastore import get_metastore_connection
from app.runtime.selective_table_full_load_executor import (
    parse_table_selection,
    render_discovery_report,
    render_selected_tables,
)
from app.runtime.unified_full_load_cli import _onboard_table
from app.services.connection_service import ConnectionService
from app.services.governance_lifecycle_service import GovernanceLifecycleService
from app.runtime.field_mapping_resolver import RuntimeFieldMappingResolver
from incremental_load.datatype_mapping import (
    map_postgresql_canonical_type,
    map_sqlserver_canonical_type,
)
from incremental_load.dependencies import dependency_batches
from incremental_load.parallel import execute_parallel
from scripts.metadata.capture_dataset_schema import (
    resolve_native_datatype_id,
    resolve_platform_id,
)

logger = logging.getLogger(__name__)

WATERMARK_COLUMN = "Last_Modified_Date"
WATERMARK_DEFAULT_EXPRESSION = "CURRENT_TIMESTAMP"
SUPPORTED_DATABASE_FAMILIES = {"POSTGRESQL", "SQL_SERVER"}


def build_parser():
    parser = incremental_cli.build_parser()
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Maximum number of independent tables to load concurrently (1-20).",
    )
    parser.add_argument(
        "--disable-parallel-execution",
        action="store_true",
        help="Load dependency-ready tables sequentially; source chunking remains enabled.",
    )
    parser.description = (
        "Discover source tables, select tables, and execute incremental "
        "UPSERT loads using Last_Modified_Date and all source columns in "
        "configurable source batches."
    )
    return parser


def _execute_dependency_batches(
    tables: list[str],
    parent_map: dict[str, set[str]],
    operation: Callable[[str], tuple[list[str], int, bool]],
    *,
    workers: int,
    parallel_enabled: bool,
) -> Iterator[tuple[list[str], int, bool]]:
    for batch in dependency_batches(tables, parent_map):
        yield from execute_parallel(
            batch,
            operation,
            workers=workers if parallel_enabled else 1,
        )


def _apply_default_scope(args: Any) -> None:
    for attribute, environment_variable in (
        ("tenant_id", "MDIP_TENANT_ID"),
        ("project_id", "MDIP_PROJECT_ID"),
        ("environment_id", "MDIP_ENVIRONMENT_ID"),
    ):
        if getattr(args, attribute) is None:
            value = os.getenv(environment_variable)
            if value is not None:
                setattr(args, attribute, int(value))


def _prompt_for_source_connection(args: Any, connection_service: Any) -> None:
    if args.source_connection_id is not None:
        return

    profiles = connection_service.list_tenant_connection_profiles()
    if not profiles:
        raise LookupError(
            "No tenant connection profiles were found in conn.connection_profile."
        )

    print("\nTENANT AND CONNECTION OPTIONS")
    for line in incremental_cli._format_table(
        ["Tenant ID", "Connection ID", "Connection Name", "Connection Role"],
        [
            [str(tenant), str(connection), connection_name, role]
            for tenant, connection, connection_name, role in profiles
        ],
    ):
        print(line)

    tenant_ids = sorted({tenant for tenant, _, _, _ in profiles})
    tenant_id = args.tenant_id
    if tenant_id is None:
        print("\nSelect the tenant ID from the list above.")
        while True:
            try:
                answer = input("Tenant ID: ").strip()
            except (EOFError, OSError) as exc:
                raise ValueError(
                    "Tenant ID is required before selecting a source connection."
                ) from exc
            try:
                tenant_id = int(answer)
            except ValueError:
                print("Enter a valid tenant ID.")
                continue
            if tenant_id in tenant_ids:
                break
            print("Select a tenant ID shown above.")
    elif tenant_id not in tenant_ids:
        raise ValueError(
            f"Tenant ID {tenant_id} has no listed connection profiles."
        )
    args.tenant_id = tenant_id

    source_profiles = [
        connection
        for tenant, connection, _, role in profiles
        if tenant == tenant_id and role.strip().upper() in {"SOURCE", "BOTH"}
    ]
    if not source_profiles:
        raise LookupError(
            f"Tenant ID {tenant_id} has no SOURCE or BOTH connection profile."
        )

    print(f"\nSource connection options for tenant {tenant_id}:")
    for line in incremental_cli._format_table(
        ["Tenant ID", "Connection ID", "Connection Name", "Connection Role"],
        [
            [str(tenant_id), str(connection), connection_name, role]
            for profile_tenant, connection, connection_name, role in profiles
            if profile_tenant == tenant_id
            and role.strip().upper() in {"SOURCE", "BOTH"}
        ],
    ):
        print(line)
    while True:
        try:
            answer = input("Source connection ID: ").strip()
        except (EOFError, OSError) as exc:
            raise ValueError(
                "Source connection ID is required."
            ) from exc
        try:
            connection_id = int(answer)
        except ValueError:
            print("Enter a valid connection ID.")
            continue
        if connection_id in source_profiles:
            args.source_connection_id = connection_id
            return
        print("Select a SOURCE or BOTH connection ID shown above.")


def _prompt_load_scope(discovered: list[str], requested: list[str] | None) -> list[str]:
    if requested:
        if len(requested) == 1 and requested[0].strip().casefold() in {"a", "all"}:
            return list(discovered)
        if len(requested) == 1 and requested[0].strip().casefold() == "s":
            requested = None
        else:
            return parse_table_selection(",".join(requested), discovered)

    while True:
        answer = input("Load all tables (A) or selected tables (S)? ").strip().casefold()
        if answer in {"a", "all"}:
            return list(discovered)
        if answer in {"s", "selected"}:
            value = input("Enter table numbers or names, comma separated: ")
            return parse_table_selection(value, discovered)
        print("Enter A or S.")


def _prompt_for_incremental_load() -> bool:
    while True:
        answer = input(
            "\nStart the incremental load for the selected tables? (Y/N): "
        ).strip().casefold()
        if answer in {"y", "yes"}:
            return True
        if answer in {"n", "no"}:
            return False
        print("Enter Y or N.")


def _resolve_tenant_project_environment_scope(args: Any) -> None:
    if args.tenant_id is None:
        raise ValueError("Tenant ID must be selected before resolving scope.")

    with get_metastore_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT project_id
                FROM sec.project
                WHERE tenant_id = %s
                ORDER BY project_id
                """,
                (args.tenant_id,),
            )
            project_ids = [int(row[0]) for row in cursor.fetchall()]
            cursor.execute(
                """
                SELECT environment_id
                FROM sec.environment
                WHERE tenant_id = %s
                ORDER BY environment_id
                """,
                (args.tenant_id,),
            )
            environment_ids = [int(row[0]) for row in cursor.fetchall()]

    if not project_ids:
        raise LookupError(
            f"No projects were found for tenant {args.tenant_id}."
        )
    if not environment_ids:
        raise LookupError(
            f"No environments were found for tenant {args.tenant_id}."
        )

    for attribute, label, choices in (
        ("project_id", "Project ID", project_ids),
        ("environment_id", "Environment ID", environment_ids),
    ):
        selected = getattr(args, attribute)
        if selected is not None:
            if selected not in choices:
                raise ValueError(
                    f"{label} {selected} does not belong to tenant "
                    f"{args.tenant_id}; valid IDs: "
                    + ", ".join(str(value) for value in choices)
                    + "."
                )
            continue
        if len(choices) == 1:
            setattr(args, attribute, choices[0])
            print(f"Resolved {label.lower()} from tenant metadata: {choices[0]}")
            continue

        print(f"\nAvailable {label.lower()}s for tenant {args.tenant_id}:")
        for value in choices:
            print(f"  {value}")
        while True:
            try:
                answer = input(f"Select {label}: ").strip()
            except (EOFError, OSError) as exc:
                raise ValueError(f"{label} is required.") from exc
            try:
                value = int(answer)
            except ValueError:
                print(f"Enter a valid {label.lower()}.")
                continue
            if value in choices:
                setattr(args, attribute, value)
                break
            print(f"Select a {label.lower()} shown above.")


def _validate_connection_types(
    source_metadata: Any,
    target_metadata: Any,
) -> None:
    source_code = source_metadata.connector_code.strip().upper()
    target_code = target_metadata.connector_code.strip().upper()
    source_family = _database_family(source_code)
    target_family = _database_family(target_code)
    if (
        source_family not in SUPPORTED_DATABASE_FAMILIES
        or target_family not in SUPPORTED_DATABASE_FAMILIES
    ):
        raise ValueError(
            "The incremental CLI supports source/target pairings for the "
            "registered PostgreSQL and SQL Server connector families. Received "
            f"{source_code!r} -> {target_code!r}."
        )


def _database_family(connector_code: str) -> str | None:
    normalized = connector_code.strip().upper()
    if "POSTGRES" in normalized:
        return "POSTGRESQL"
    if any(token in normalized for token in ("SQL_SERVER", "SQLSERVER", "MSSQL")):
        return "SQL_SERVER"
    return None


def _select_all_columns(
    table_name: str,
    source_columns: list[dict[str, Any]],
    primary_keys: list[str],
) -> list[dict[str, Any]]:
    columns_by_name = {
        str(column["column_name"]).casefold(): column
        for column in source_columns
    }
    watermark = columns_by_name.get(WATERMARK_COLUMN.casefold())
    if watermark is None:
        raise ValueError(
            f"Source table {table_name!r} must contain the mandatory "
            f"watermark column {WATERMARK_COLUMN!r}."
        )
    watermark_type = str(watermark.get("data_type", "")).casefold()
    if not any(token in watermark_type for token in ("timestamp", "datetime", "date")):
        raise ValueError(
            f"Watermark column {WATERMARK_COLUMN!r} on {table_name!r} "
            f"must be a timestamp/date field, not {watermark_type!r}."
        )

    for primary_key in primary_keys:
        if primary_key.casefold() not in columns_by_name:
            raise ValueError(
                f"Required source primary-key column {primary_key!r} was not found "
                f"on {table_name!r}."
            )

    return sorted(
        source_columns,
        key=lambda column: column.get(
            "ordinal_position", column.get("ordinal_no", 0)
        ),
    )


def _discover_parent_tables(
    source_connector: Any,
    source_schema: str,
    batch_size: int,
) -> dict[str, set[str]]:
    escaped_schema = source_schema.replace("'", "''")
    query = f"""
        SELECT DISTINCT child.table_name, parent.table_name
        FROM information_schema.referential_constraints AS rc
        JOIN information_schema.key_column_usage AS child
          ON child.constraint_catalog = rc.constraint_catalog
         AND child.constraint_schema = rc.constraint_schema
         AND child.constraint_name = rc.constraint_name
        JOIN information_schema.constraint_column_usage AS parent
          ON parent.constraint_catalog = rc.unique_constraint_catalog
         AND parent.constraint_schema = rc.unique_constraint_schema
         AND parent.constraint_name = rc.unique_constraint_name
        WHERE child.table_schema = '{escaped_schema}'
          AND parent.table_schema = '{escaped_schema}'
    """
    relationships: dict[str, set[str]] = {}
    for batch in source_connector.read_batches(query=query, batch_size=batch_size):
        for child_name, parent_name in batch:
            relationships.setdefault(str(child_name).casefold(), set()).add(
                str(parent_name)
            )
    return relationships


def _add_required_parents(
    selected: list[str],
    discovered: list[str],
    parent_map: dict[str, set[str]],
    *,
    interactive: bool,
) -> list[str]:
    discovered_by_name = {name.casefold(): name for name in discovered}
    selected_names = {name.casefold() for name in selected}
    index = 0
    while index < len(selected):
        child = selected[index]
        index += 1
        for parent_key in sorted(parent_map.get(child.casefold(), set())):
            parent = discovered_by_name.get(parent_key.casefold())
            if parent is None or parent.casefold() in selected_names:
                continue
            print(f"\nSelected Table: {child}\nParent Table Required: {parent}")
            if interactive:
                while True:
                    answer = input(f"Do you want to include {parent} table? (Y/N): ").strip().casefold()
                    if answer in {"y", "yes"}:
                        break
                    if answer in {"n", "no"}:
                        raise ValueError(
                            f"Cannot load {child!r} without required parent "
                            f"table {parent!r}."
                        )
                    print("Enter Y or N.")
            selected.append(parent)
            selected_names.add(parent.casefold())
    return selected


def _refresh_table_metadata(
    source_connection_id: int,
    source_schema: str,
    table_name: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    connector = incremental_cli._resolve_connector(source_connection_id)
    connected = False
    try:
        connector.connect()
        connected = True
        return (
            connector.list_columns(source_schema, table_name),
            connector.primary_key_columns(source_schema, table_name),
        )
    finally:
        if connected:
            connector.close()


def _map_source_columns_by_canonical_datatype(
    source_connector: Any,
    source_columns: list[dict[str, Any]],
    target_connector: Any,
) -> list[dict[str, Any]]:
    target_family = _database_family(
        target_connector.metadata.connector_code
    )
    if target_family == "POSTGRESQL":
        map_target_type = map_postgresql_canonical_type
    elif target_family == "SQL_SERVER":
        map_target_type = map_sqlserver_canonical_type
    else:
        raise ValueError(
            "Canonical target datatype mapping is unsupported for connector "
            f"{target_connector.metadata.connector_code!r}."
        )

    native_ids_by_name: dict[str, int] = {}
    with get_metastore_connection() as connection:
        with connection.cursor() as cursor:
            platform_id = resolve_platform_id(
                cursor,
                source_connector.metadata.connector_id,
            )
            for column in source_columns:
                name = str(column["column_name"])
                native_ids_by_name[name.casefold()] = resolve_native_datatype_id(
                    cursor,
                    platform_id,
                    str(column["data_type"]),
                )

            cursor.execute(
                """
                SELECT native.native_datatype_id,
                       canonical.canonical_code,
                       canonical.family_code
                FROM dtype.native_datatype AS native
                INNER JOIN dtype.canonical_datatype AS canonical
                  ON canonical.canonical_datatype_id =
                     native.canonical_datatype_id
                WHERE native.native_datatype_id = ANY(%s)
                  AND native.status_code = 'ACTIVE'
                  AND canonical.status_code = 'ACTIVE'
                """,
                (list(set(native_ids_by_name.values())),),
            )
            canonical_by_native = {
                int(native_id): (str(code), str(family))
                for native_id, code, family in cursor.fetchall()
            }

    mapped_columns: list[dict[str, Any]] = []
    for column in source_columns:
        name = str(column["column_name"])
        native_id = native_ids_by_name[name.casefold()]
        canonical = canonical_by_native.get(native_id)
        if canonical is None:
            raise LookupError(
                f"Canonical datatype metadata is missing for source column "
                f"{name!r} (native datatype ID {native_id})."
            )
        mapped_columns.append(
            map_target_type(
                column,
                canonical_code=canonical[0],
                family_code=canonical[1],
            )
        )
    return mapped_columns


def _refresh_connections(
    executor: MultiTableFullLoadExecutor,
) -> None:
    resolver = executor._connection_resolver
    source_connector = resolver.resolve(executor.source_connection_id)
    target_connector = resolver.resolve(executor.target_connection_id)
    source_connected = target_connected = False
    try:
        source_connector.connect()
        source_connected = True
        target_connector.connect()
        target_connected = True
    finally:
        if target_connected:
            executor._close_connector(target_connector, "target")
        if source_connected:
            executor._close_connector(source_connector, "source")


def _match_target_table_name(
    source_table_name: str,
    target_table_names: list[str],
) -> str:
    """Reuse a unique case-insensitive target match, preferring exact case."""
    if source_table_name in target_table_names:
        return source_table_name
    matches = [
        table_name
        for table_name in target_table_names
        if table_name.casefold() == source_table_name.casefold()
    ]
    if len(matches) > 1:
        raise LookupError(
            f"Multiple target tables match source table "
            f"{source_table_name!r} case-insensitively: "
            + ", ".join(matches)
        )
    return matches[0] if matches else source_table_name


def _resolve_target_table_name(
    executor: MultiTableFullLoadExecutor,
    target_schema: str,
    source_table_name: str,
) -> str:
    """Resolve an existing target table name, or use the source name."""
    target_connector = executor._connection_resolver.resolve(
        executor.target_connection_id
    )
    connected = False
    try:
        target_connector.connect()
        connected = True
        tables = target_connector.list_tables(target_schema)
        return _match_target_table_name(source_table_name, tables)
    finally:
        if connected:
            executor._close_connector(target_connector, "target")


def _prepare_selected_target(
    executor: MultiTableFullLoadExecutor,
    *,
    source_schema: str,
    target_schema: str,
    table_name: str,
    target_table_name: str,
    source_columns: list[dict[str, Any]],
    selected_columns: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], bool]:
    source_connector = executor._connection_resolver.resolve(executor.source_connection_id)
    target_connector = executor._connection_resolver.resolve(executor.target_connection_id)
    source_connected = target_connected = False
    try:
        source_connector.connect()
        source_connected = True
        target_connector.connect()
        target_connected = True
        executor._prepare_target_schema(target_connector, target_schema)
        target_existed = target_connector.table_exists(
            target_schema,
            target_table_name,
        )

        canonical_source_columns = _map_source_columns_by_canonical_datatype(
            source_connector,
            source_columns,
            target_connector,
        )
        canonical_columns_by_name = {
            str(column["column_name"]).casefold(): column
            for column in canonical_source_columns
        }
        chosen = [
            canonical_columns_by_name[str(column["column_name"]).casefold()]
            for column in selected_columns
        ]
        if target_existed:
            target_names = {
                str(column["column_name"]).casefold()
                for column in target_connector.list_columns(
                    target_schema,
                    target_table_name,
                )
            }
            chosen_names = {
                str(column["column_name"]).casefold() for column in chosen
            }
            for column in canonical_source_columns:
                name = str(column["column_name"]).casefold()
                if name not in target_names and name not in chosen_names:
                    chosen.append(column)
                    chosen_names.add(name)

        target_preparation_columns = [dict(column) for column in chosen]
        watermark = next(
            column
            for column in target_preparation_columns
            if str(column["column_name"]).casefold() == WATERMARK_COLUMN.casefold()
        )
        watermark["column_default"] = WATERMARK_DEFAULT_EXPRESSION

        if not target_existed:
            source_key_names = {
                str(column["column_name"]).casefold()
                for column in source_columns
                if column.get("is_primary_key") is True
            }
            if not source_key_names:
                source_key_names = {
                    name.casefold()
                    for name in source_connector.primary_key_columns(
                        source_schema, table_name
                    )
                }
            for column in target_preparation_columns:
                if str(column["column_name"]).casefold() in source_key_names:
                    column["is_primary_key"] = True

        executor._ensure_target_table(
            source_connector,
            target_connector,
            target_schema,
            target_table_name,
            target_preparation_columns,
        )
        source_key_names = source_connector.primary_key_columns(
            source_schema, table_name
        )
        target_key_names = list(source_key_names)
        ensure_primary_key = getattr(target_connector, "ensure_primary_key", None)
        if callable(ensure_primary_key):
            ensure_primary_key(
                target_schema,
                target_table_name,
                target_key_names,
            )
            target_connector.commit()
        actual_key_names = target_connector.primary_key_columns(
            target_schema,
            target_table_name,
        )
        if actual_key_names and {
            name.casefold() for name in actual_key_names
        } != {name.casefold() for name in target_key_names}:
            raise ValueError(
                f"Target table {target_schema}.{target_table_name} must use a "
                "primary key matching the source primary key for in-place "
                f"incremental updates; found {actual_key_names}."
            )
        actual_columns = target_connector.list_columns(
            target_schema,
            target_table_name,
        )
        target_names = {
            str(column["column_name"]).casefold() for column in actual_columns
        }
        selected_names = {
            str(column["column_name"]).casefold() for column in chosen
        }
        missing = sorted(selected_names - target_names)
        if missing:
            raise ValueError(
                f"Target table {target_schema}.{target_table_name} is missing "
                f"selected columns: {', '.join(missing)}."
            )
        prepared_target_columns = [
                column
                for column in actual_columns
                if str(column["column_name"]).casefold() in selected_names
            ]
        for column in prepared_target_columns:
            if str(column["column_name"]).casefold() == WATERMARK_COLUMN.casefold():
                column["column_default"] = WATERMARK_DEFAULT_EXPRESSION
        return prepared_target_columns, target_existed
    finally:
        if target_connected:
            executor._close_connector(target_connector, "target")
        if source_connected:
            executor._close_connector(source_connector, "source")


def _refresh_selected_connections(
    executor: MultiTableFullLoadExecutor,
    *,
    source_schema: str,
    target_schema: str,
    table_name: str,
    target_table_name: str,
    selected_names: list[str],
) -> None:
    source_connector = executor._connection_resolver.resolve(
        executor.source_connection_id
    )
    target_connector = executor._connection_resolver.resolve(
        executor.target_connection_id
    )
    source_connected = target_connected = False
    try:
        source_connector.connect()
        source_connected = True
        target_connector.connect()
        target_connected = True

        source_names = {
            str(column["column_name"]).casefold()
            for column in source_connector.list_columns(source_schema, table_name)
        }
        target_names = {
            str(column["column_name"]).casefold()
            for column in target_connector.list_columns(
                target_schema,
                target_table_name,
            )
        }
        selected = {name.casefold() for name in selected_names}
        missing_source = sorted(selected - source_names)
        missing_target = sorted(selected - target_names)
        if missing_source:
            raise ValueError(
                f"Selected source columns disappeared after refresh for "
                f"{source_schema}.{table_name}: {', '.join(missing_source)}."
            )
        if missing_target:
            raise ValueError(
                f"Selected target columns are unavailable after refresh for "
                f"{target_schema}.{target_table_name}: "
                f"{', '.join(missing_target)}."
            )
    finally:
        if target_connected:
            executor._close_connector(target_connector, "target")
        if source_connected:
            executor._close_connector(source_connector, "source")


def _load_selected_incremental(
    *,
    source_connection_id: int,
    target_connection_id: int,
    source_schema: str,
    target_schema: str,
    table_name: str,
    target_table_name: str,
    selected_source_names: list[str],
    plan: Any,
    tenant_id: int,
) -> dict[str, Any]:
    field_mappings = RuntimeFieldMappingResolver().resolve(
        mapping_version_id=plan.mapping.mapping_version_id,
        tenant_id=tenant_id,
    )
    selected = {name.casefold() for name in selected_source_names}
    field_mappings = [
        item for item in field_mappings
        if item.source_field_name.casefold() in selected
    ]
    mapped = {item.source_field_name.casefold() for item in field_mappings}
    missing = selected - mapped
    if missing:
        raise ValueError(
            "Selected columns have no metadata mapping: "
            + ", ".join(sorted(missing))
        )
    if any(item.mapping_type_code.strip().upper() != "DIRECT" for item in field_mappings):
        raise ValueError("Incremental UPSERT requires DIRECT column mappings.")

    return IncrementalAppendExecutor(
        batch_size=plan.load_config.batch_size
    ).execute_table(
        source_connector=incremental_cli._resolve_connector(source_connection_id),
        target_connector=incremental_cli._resolve_connector(target_connection_id),
        source_schema=source_schema,
        target_schema=target_schema,
        source_table=table_name,
        target_table=target_table_name,
        column_mappings=[
            (item.source_field_name, item.target_field_name)
            for item in field_mappings
        ],
        watermark_column=next(
            item.source_field_name
            for item in field_mappings
            if item.source_field_name.casefold() == WATERMARK_COLUMN.casefold()
        ),
        version_column=next(
            item.source_field_name
            for item in field_mappings
            if item.source_field_name.casefold() == WATERMARK_COLUMN.casefold()
        ),
        incremental_config=plan.incremental_config,
        tenant_id=tenant_id,
        upsert=True,
    )


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if not 1 <= args.max_workers <= 20:
        parser.error("--max-workers must be between 1 and 20.")
    connection_service = ConnectionService()
    try:
        _prompt_for_source_connection(args, connection_service)
        incremental_cli._prompt_for_missing_arguments(args)
        incremental_cli._resolve_scope_from_bindings(args)
        _apply_default_scope(args)
        if args.tenant_id is None:
            incremental_cli._prompt_for_missing_scope(args)
        _resolve_tenant_project_environment_scope(args)
    except ValueError as exc:
        parser.error(str(exc))
    if min(
        args.source_connection_id,
        args.target_connection_id,
        args.tenant_id,
        args.project_id,
        args.environment_id,
        args.batch_size,
    ) <= 0:
        parser.error("Connection, scope IDs, and batch size must be positive.")
    if (
        args.watermark_column
        and args.watermark_column.casefold() != WATERMARK_COLUMN.casefold()
    ):
        raise ValueError(
            f"This CLI requires the watermark column {WATERMARK_COLUMN!r}."
        )
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")

    source_metadata = connection_service.get_connection_metadata(args.source_connection_id)
    target_metadata = connection_service.get_connection_metadata(args.target_connection_id)
    _validate_connection_types(source_metadata, target_metadata)
    executor = MultiTableFullLoadExecutor(
        source_connection_id=args.source_connection_id,
        target_connection_id=args.target_connection_id,
        batch_size=args.batch_size,
    )

    discovered = executor.discover_source_tables(args.source_schema)
    print(render_discovery_report(args.source_schema, discovered))
    if not discovered:
        raise LookupError(f"No source tables found in schema {args.source_schema!r}.")
    selected = _prompt_load_scope(discovered, args.tables)
    print("\nRefreshing source and target connections after table selection.")
    _refresh_connections(executor)

    source_connector = incremental_cli._resolve_connector(args.source_connection_id)
    source_connector.connect()
    try:
        parent_map = _discover_parent_tables(
            source_connector, args.source_schema, args.batch_size
        )
    finally:
        source_connector.close()
    selected = _add_required_parents(
        selected,
        discovered,
        parent_map,
        interactive=not args.execute,
    )
    print(render_selected_tables(selected))
    print(
        "\nPreparing target tables and metadata only. "
        "No source data will be loaded before confirmation."
    )

    onboarded: dict[
        str, tuple[Any, dict[str, Any], Any, str, list[str], str]
    ] = {}
    summary: list[list[str]] = []
    successful = True
    total_columns = total_records = 0
    start_clock = datetime.now()
    run_started = perf_counter()

    for table_name in selected:
        target_table_name = table_name
        try:
            source_columns, primary_keys = _refresh_table_metadata(
                args.source_connection_id, args.source_schema, table_name
            )
            chosen = _select_all_columns(
                table_name,
                source_columns,
                primary_keys,
            )
            target_table_name = _resolve_target_table_name(
                executor,
                args.target_schema,
                table_name,
            )
            target_columns, _ = _prepare_selected_target(
                executor,
                source_schema=args.source_schema,
                target_schema=args.target_schema,
                table_name=table_name,
                target_table_name=target_table_name,
                source_columns=source_columns,
                selected_columns=chosen,
            )
            selected_names = [str(column["column_name"]) for column in chosen]
            metadata = _onboard_table(
                source_metadata=source_metadata,
                target_metadata=target_metadata,
                source_columns=chosen,
                target_columns=target_columns,
                source_schema=args.source_schema,
                target_schema=args.target_schema,
                table_name=table_name,
                tenant_id=args.tenant_id,
                project_id=args.project_id,
                environment_id=args.environment_id,
                batch_size=args.batch_size,
                datatype_mapping_set_id=args.datatype_mapping_set_id,
                target_table_name=target_table_name,
            )
            incremental_cli._reconcile_incremental_field_mappings(
                tenant_id=args.tenant_id,
                mapping_version_id=int(metadata["mapping_version_id"]),
                source_fields=metadata["source_fields"],
                target_fields=metadata["target_fields"],
                watermark_column=next(
                    name for name in selected_names
                    if name.casefold() == WATERMARK_COLUMN.casefold()
                ),
                source_column_names=selected_names,
            )
            watermark_field_id = next(
                int(field["field_id"])
                for field in metadata["source_fields"]
                if str(field["field_name"]).casefold() == WATERMARK_COLUMN.casefold()
            )
            incremental_cli._configure_incremental_metadata(
                tenant_id=args.tenant_id,
                mapping_version_id=int(metadata["mapping_version_id"]),
                watermark_field_id=watermark_field_id,
                watermark_column=WATERMARK_COLUMN,
                batch_size=args.batch_size,
                load_strategy_code="UPSERT",
            )
            governance = GovernanceLifecycleService().activate_and_publish(
                tenant_id=args.tenant_id,
                project_id=args.project_id,
                environment_id=args.environment_id,
                mapping_version_id=int(metadata["mapping_version_id"]),
                pipeline_version_id=int(metadata["pipeline_version_id"]),
                auto_governance=True if args.auto_governance else None,
            )
            _refresh_selected_connections(
                executor,
                source_schema=args.source_schema,
                target_schema=args.target_schema,
                table_name=table_name,
                target_table_name=target_table_name,
                selected_names=selected_names,
            )
            onboarded[table_name] = (
                None,
                metadata,
                governance,
                WATERMARK_COLUMN,
                selected_names,
                target_table_name,
            )
            total_columns += len(selected_names)
        except Exception as exc:
            successful = False
            logger.exception("Incremental onboarding failed for %s.", table_name)
            summary.append([
                f"{args.source_schema}.{table_name}",
                f"{args.target_schema}.{target_table_name}",
                "FAILED", "0", "0", "0", "0", "Unknown", "Unknown",
                "0.00s", f"{type(exc).__name__}: {exc}",
            ])

    load_requested = args.execute
    if onboarded:
        print("\nINCREMENTAL LOAD READY")
        print(
            "Column mappings and target metadata are prepared; source and "
            "target connections are refreshed."
        )
        print("All source columns are mapped for each selected table.")
        print(
            f"Incremental changes are detected by {WATERMARK_COLUMN} and "
            "upserted by source primary key. New rows are inserted and "
            "changed rows update the existing target row."
        )
        print(
            f"The source {WATERMARK_COLUMN} advances the checkpoint; the target "
            "column is stamped with the target database's current UTC time."
        )
        if not load_requested:
            load_requested = _prompt_for_incremental_load()
        if not load_requested:
            print("Incremental load declined; prepared target tables and metadata were retained.")

    def load_table(table_name: str) -> tuple[list[str], int, bool]:
        (
            _,
            metadata,
            governance,
            _,
            selected_names,
            target_table_name,
        ) = onboarded[table_name]
        if not load_requested:
            return ([
                f"{args.source_schema}.{table_name}",
                f"{args.target_schema}.{target_table_name}",
                "SKIPPED", "0", "0", "0", "0",
                governance.mapping_status, governance.pipeline_status,
                "0.00s", "Incremental load was declined.",
            ], 0, True)

        execution_id: int | None = None
        extracted = inserted = updated = duplicates = 0
        highest: datetime | None = None
        table_started = perf_counter()
        try:
            mapping_version_id = int(metadata["mapping_version_id"])
            plan = incremental_cli._resolve_incremental_plan(
                int(metadata["pipeline_version_id"]), mapping_version_id
            )
            if plan.incremental_config is None:
                raise LookupError(
                    f"Incremental configuration is missing for mapping "
                    f"version {mapping_version_id}."
                )
            previous = IncrementalAppendExecutor.read_checkpoint(
                mapping_version_id=mapping_version_id,
                tenant_id=args.tenant_id,
                initial_value=plan.incremental_config.initial_watermark_value,
            )
            execution_id = incremental_cli._start_incremental_execution(
                tenant_id=args.tenant_id,
                project_id=args.project_id,
                environment_id=args.environment_id,
                mapping_version_id=mapping_version_id,
                source_connection_id=args.source_connection_id,
                target_connection_id=args.target_connection_id,
                source_schema=args.source_schema,
                target_schema=args.target_schema,
                table_name=table_name,
                previous_watermark=previous.isoformat() if previous else "",
                load_strategy_code="UPSERT",
            )
            result = _load_selected_incremental(
                source_connection_id=args.source_connection_id,
                target_connection_id=args.target_connection_id,
                source_schema=args.source_schema,
                target_schema=args.target_schema,
                table_name=table_name,
                target_table_name=target_table_name,
                selected_source_names=selected_names,
                plan=plan,
                tenant_id=args.tenant_id,
            )
            extracted = int(result["extracted"])
            inserted = int(result["inserted"])
            updated = int(result["updated"])
            duplicates = int(result["duplicates"])
            highest = result["current_watermark"]
            elapsed = f"{perf_counter() - table_started:.2f}s"
            incremental_cli._finish_incremental_execution(
                execution_id,
                status="SUCCESS",
                extracted=extracted,
                inserted=inserted,
                updated=updated,
                duplicates=duplicates,
                current_watermark=highest,
            )
            return ([
                f"{args.source_schema}.{table_name}",
                f"{args.target_schema}.{target_table_name}",
                "SUCCESS", str(inserted + updated), str(inserted),
                str(updated), str(duplicates),
                governance.mapping_status, governance.pipeline_status, elapsed, "",
            ], inserted + updated, True)
        except Exception as exc:
            logger.exception("Incremental load failed for %s.", table_name)
            if execution_id is not None:
                incremental_cli._finish_incremental_execution(
                    execution_id,
                    status="FAILED",
                    extracted=extracted,
                    inserted=inserted,
                    updated=updated,
                    duplicates=duplicates,
                    current_watermark=highest,
                    error_details=f"{type(exc).__name__}: {exc}",
                )
            return ([
                f"{args.source_schema}.{table_name}",
                f"{args.target_schema}.{target_table_name}",
                "FAILED", str(extracted), str(inserted), str(updated),
                str(duplicates),
                governance.mapping_status, governance.pipeline_status,
                f"{perf_counter() - table_started:.2f}s",
                f"{type(exc).__name__}: {exc}",
            ], 0, False)

    for row, inserted, table_successful in _execute_dependency_batches(
        list(onboarded),
        parent_map,
        load_table,
        workers=args.max_workers,
        parallel_enabled=not args.disable_parallel_execution,
    ):
        summary.append(row)
        total_records += inserted
        successful = successful and table_successful

    end_clock = datetime.now()
    print("\nINCREMENTAL TABLE EXECUTION STATUS")
    for line in incremental_cli._format_table(
        [
            "Source Table", "Target Table", "Status", "Affected Rows",
            "Inserted", "Updated", "Duplicates", "Mapping", "Pipeline",
            "Load Time", "Error Details",
        ],
        summary,
    ):
        print(line)
    print("\n--------------------------------------")
    print("Incremental Load Execution Summary")
    print("--------------------------------------")
    print(f"Source ID          : {args.source_connection_id}")
    print(f"Target ID          : {args.target_connection_id}")
    print("Load Type          : Incremental")
    print(f"Tables Processed   : {len(selected)}")
    print(f"Columns Processed  : {total_columns}")
    print(f"Records Loaded     : {total_records}")
    print(f"Start Time         : {start_clock:%H:%M:%S}")
    print(f"End Time           : {end_clock:%H:%M:%S}")
    print(f"Execution Time     : {perf_counter() - run_started:.2f} Seconds")
    status = "Failed" if not successful else ("Success" if load_requested else "Skipped")
    print(f"Status             : {status}")
    print("--------------------------------------")
    return 0 if successful else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (LookupError, RuntimeError, ValueError) as exc:
        logger.error("%s: %s", type(exc).__name__, exc)
        raise SystemExit(1) from exc
