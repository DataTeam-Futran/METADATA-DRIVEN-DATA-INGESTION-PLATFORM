"""Run metadata pipeline tasks or interactively selected table loads."""

from __future__ import annotations

import argparse
import getpass
import logging
import os
import sys
import time
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

from dotenv import load_dotenv

if TYPE_CHECKING:
    from app.runtime.runtime_connection_details import RuntimeConnectionDetails


def configure_logging() -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    if root_logger.handlers:
        return

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(message)s "
        "pipeline_id=%(pipeline_id)s pipeline_run_id=%(pipeline_run_id)s "
        "task_id=%(task_id)s table_name=%(table_name)s "
        "start_time=%(start_time)s end_time=%(end_time)s "
        "duration_seconds=%(duration_seconds)s status=%(status)s "
        "error_message=%(error_message)s",
        defaults={
            "pipeline_id": "-",
            "pipeline_run_id": "-",
            "task_id": "-",
            "table_name": "-",
            "start_time": "-",
            "end_time": "-",
            "duration_seconds": "-",
            "status": "-",
            "error_message": "-",
        },
    )
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    root_logger.addHandler(handler)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipeline-version-id", type=int)
    parser.add_argument("--tenant-id", type=int)
    parser.add_argument("--environment-id", type=int)
    parser.add_argument(
        "--select-tables",
        action="store_true",
        help=(
            "Discover source tables, prompt for a selection, and load "
            "same-name tables into matching source-schema destinations while "
            "registering reusable metadata and runtime run records."
        ),
    )
    parser.add_argument(
        "--reconcile-after-load",
        action="store_true",
        help=(
            "After a successful selected-table load, compare actual source "
            "and target row counts for the selected mappings."
        ),
    )
    parser.add_argument("--tenant-code")
    parser.add_argument("--tenant-name")
    parser.add_argument("--project-code")
    parser.add_argument("--project-name")
    parser.add_argument("--environment-code")
    parser.add_argument("--environment-name")
    parser.add_argument("--system-code")
    parser.add_argument("--system-name")
    parser.add_argument(
        "--target-schema",
        help=(
            "Optional destination schema override for all selected tables. "
            "By default, each source schema is mirrored in the target."
        ),
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help=(
            "Rows per source batch for selected-table loads. If omitted in "
            "--select-tables mode, the CLI prompts (default: 1000)."
        ),
    )
    parser.add_argument(
        "--max-parallel-tasks",
        "--max-workers",
        dest="max_parallel_tasks",
        type=int,
        default=None,
        help=(
            "Override MDIP_MAX_PARALLEL_TASKS "
            "(default: auto-detected from available CPU capacity)."
        ),
    )
    parser.add_argument(
        "--retry-count",
        type=int,
        default=None,
        help="Override MDIP_RETRY_COUNT (default: 3).",
    )
    parser.add_argument(
        "--retry-delay-seconds",
        type=float,
        default=None,
        help="Override MDIP_RETRY_DELAY_SECONDS (default: 1).",
    )
    parser.add_argument(
        "--disable-parallel-execution",
        action="store_true",
        help="Run table tasks sequentially, regardless of worker limit.",
    )
    parser.add_argument(
        "--confirm-target-replacement",
        action="store_true",
        help=(
            "Required: FULL/TRUNCATE_INSERT tasks replace existing rows "
            "in their target tables."
        ),
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Path to metastore settings (default: .env).",
    )
    parser.add_argument(
        "--metadata-connections",
        action="store_true",
        help=(
            "Use the legacy source and target connection details from "
            "metadata instead of prompting for runtime endpoints."
        ),
    )
    parser.add_argument(
        "--prompt-source-password",
        action="store_true",
        help=(
            "With --metadata-connections, prompt for the legacy source "
            "password without echoing it."
        ),
    )
    parser.add_argument(
        "--prompt-target-password",
        action="store_true",
        help=(
            "With --metadata-connections, prompt for the legacy target "
            "password without echoing it."
        ),
    )
    args = parser.parse_args()

    if args.batch_size is not None and args.batch_size <= 0:
        parser.error("--batch-size must be greater than zero.")
    if (
        args.max_parallel_tasks is not None
        and not 1 <= args.max_parallel_tasks <= 20
    ):
        parser.error("--max-parallel-tasks must be between 1 and 20.")

    if args.select_tables:
        if args.metadata_connections:
            parser.error(
                "--select-tables requires runtime source and target "
                "connection prompts; --metadata-connections is not supported."
            )
    elif (
        args.pipeline_version_id is None
        or args.tenant_id is None
        or args.environment_id is None
    ):
        parser.error(
            "--pipeline-version-id, --tenant-id, and --environment-id "
            "are required unless --select-tables is used."
        )

    if (
        (args.prompt_source_password or args.prompt_target_password)
        and not args.metadata_connections
    ):
        parser.error(
            "--prompt-source-password and --prompt-target-password are "
            "legacy options; use the interactive runtime connection prompts "
            "or add --metadata-connections."
        )
    if not args.confirm_target_replacement:
        parser.error(
            "refusing to run without --confirm-target-replacement; "
            "pipeline tasks may truncate destination tables"
        )
    _load_metastore_environment(args.env_file)
    configure_logging()

    repository_root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repository_root))

    from app.runtime.parallel_pipeline_executor import (
        ParallelTaskExecutionError,
        ParallelPipelineExecutor,
        PreExecutionValidationError,
    )
    from app.core.config import get_settings
    from app.runtime.runtime_connection_details import (
        RuntimeConnectionDetails,
    )

    source_connection_details = None
    target_connection_details = None
    if args.metadata_connections:
        if args.prompt_source_password or args.prompt_target_password:
            import os

            if args.prompt_source_password:
                _set_prompted_password(
                    "MDIP_DEMO_POSTGRES_PASSWORD",
                    "Source database password: ",
                    os.environ,
                )
            if args.prompt_target_password:
                _set_prompted_password(
                    "MDIP_TARGET_DB_PASSWORD",
                    "Target database password: ",
                    os.environ,
                )
    else:
        source_connection_details = _prompt_connection_details(
            "source",
            RuntimeConnectionDetails,
        )
        target_connection_details = _prompt_connection_details(
            "target",
            RuntimeConnectionDetails,
        )

    settings = get_settings()
    if args.select_tables:
        from app.runtime.selected_table_executor import (
            SelectedTableExecutor,
        )

        worker_limit = (
            args.max_parallel_tasks
            if args.max_parallel_tasks is not None
            else settings.max_parallel_tasks
        )
        if (
            args.disable_parallel_execution
            or not settings.parallel_execution_enabled
        ):
            worker_limit = 1
        if source_connection_details is None or target_connection_details is None:
            raise RuntimeError(
                "Runtime source and target details are required for "
                "interactive table selection."
            )
        selected_executor = SelectedTableExecutor(
            source_details=source_connection_details,
            target_details=target_connection_details,
            max_parallel_tasks=worker_limit,
            retry_count=(
                args.retry_count
                if args.retry_count is not None
                else settings.retry_count
            ),
            retry_delay_seconds=(
                args.retry_delay_seconds
                if args.retry_delay_seconds is not None
                else settings.retry_delay_seconds
            ),
        )
        available_tables = selected_executor.discover_source_tables()
        if not available_tables:
            raise SystemExit(
                "No base tables were found in the connected source database."
            )
        source_row_counts = selected_executor.count_source_rows(
            available_tables
        )
        selected_tables = _prompt_table_selection(
            available_tables,
            source_row_counts,
        )
        if (
            not args.disable_parallel_execution
            and settings.parallel_execution_enabled
            and args.max_parallel_tasks is None
        ):
            worker_limit = _prompt_worker_limit(worker_limit)
        if args.batch_size is not None:
            batch_size = args.batch_size
        elif any(
            source_row_counts[table] > 1000
            for table in selected_tables
        ):
            batch_size = _prompt_positive_integer(
                "Rows per source batch (chunk size)",
                1000,
            )
        else:
            batch_size = 1000
            print(
                "\nSelected tables contain at most 1,000 rows each; "
                "using the default chunk size of 1,000."
            )
        if worker_limit != selected_executor._max_parallel_tasks:
            selected_executor = SelectedTableExecutor(
                source_details=source_connection_details,
                target_details=target_connection_details,
                max_parallel_tasks=worker_limit,
                retry_count=(
                    args.retry_count
                    if args.retry_count is not None
                    else settings.retry_count
                ),
                retry_delay_seconds=(
                    args.retry_delay_seconds
                    if args.retry_delay_seconds is not None
                    else settings.retry_delay_seconds
                ),
            )
        print(
            f"\nSelected worker ceiling: {worker_limit}; "
            f"rows per source batch: {batch_size}."
        )
        destination_schema_override = (
            args.target_schema.strip()
            if args.target_schema and args.target_schema.strip()
            else None
        )
        target_schema = (
            destination_schema_override
            if destination_schema_override
            else selected_tables[0].schema_name
        )
        if not target_schema:
            raise ValueError("Target schema must not be empty.")
        selected_tables = _map_destination_schemas(
            selected_tables,
            destination_schema_override,
        )
        try:
            selected_executor.validate_unique_destination_names(
                selected_tables,
                target_schema,
            )
        except ValueError as exc:
            raise SystemExit(
                f"Selected-table validation failed before target changes. "
                f"{exc}"
            ) from None
        from app.runtime.selected_table_metadata import (
            create_missing_target_objects,
            register_selected_pipeline,
        )

        print("\nSelected source-to-target mappings:")
        for table in selected_tables:
            print(
                f"  {table.qualified_name} -> "
                f"{table.destination_schema(target_schema)}."
                f"{table.destination_table_name}"
            )
        try:
            identity = _validate_metadata_identity(
                _prompt_metadata_identity(args)
            )
        except ValueError as exc:
            raise SystemExit(
                "Metadata identity validation failed before target changes. "
                f"{exc}"
            ) from None

        created_targets = create_missing_target_objects(
            source_details=source_connection_details,
            target_details=target_connection_details,
            selected_tables=selected_tables,
            target_schema=target_schema,
        )
        if created_targets:
            print(
                "\nDestination provisioning completed for these new or "
                "updated tables:"
            )
            for target_table in created_targets:
                print(f"  {target_table}")
        try:
            selected_executor.validate_selected_tables(
                selected_tables,
                target_schema,
            )
        except ValueError as exc:
            raise SystemExit(
                "Selected-table validation failed before any target "
                f"writes. {exc}"
            ) from None
        print(
            "\nRegistering connection profiles, catalog schemas, direct "
            "mappings, load configuration, and a published pipeline. "
            "Passwords are stored only as environment-variable references."
        )
        try:
            metadata = register_selected_pipeline(
                source_details=source_connection_details,
                target_details=target_connection_details,
                selected_tables=selected_tables,
                target_schema=target_schema,
                batch_size=batch_size,
                **identity,
            )
        except ValueError as exc:
            raise SystemExit(
                "Metadata registration failed. Check whether the tenant, "
                "project, environment, or system code already exists with "
                "different or inactive metadata. Reuse the matching existing "
                "name/status or enter a new unused code. "
                f"Details: {exc}"
            ) from None
        print(
            "Metadata registered: "
            f"tenant_id={metadata.tenant_id}, "
            f"project_id={metadata.project_id}, "
            f"environment_id={metadata.environment_id}, "
            f"system_id={metadata.system_id}, "
            f"pipeline_version_id={metadata.pipeline_version_id}"
        )
        for role in ("SOURCE", "TARGET"):
            print(
                f"  {role.lower()} credential_id="
                f"{metadata.credential_ids[role]}, "
                f"connection_id={metadata.connection_ids[role]}"
            )
        destinations_by_source = {
            table.qualified_name: (
                table.destination_schema(target_schema),
                table.destination_table_name,
            )
            for table in selected_tables
        }
        for table_name in sorted(metadata.task_ids_by_table):
            source_dataset_id, target_dataset_id = (
                metadata.dataset_ids_by_table[table_name]
            )
            destination_schema, destination_table = (
                destinations_by_source[table_name]
            )
            print(
                f"  {table_name} -> {destination_schema}."
                f"{destination_table}: "
                f"source_dataset_id={source_dataset_id}, "
                f"target_dataset_id={target_dataset_id}, "
                f"mapping_version_id="
                f"{metadata.mapping_version_ids_by_table[table_name]}, "
                f"task_id={metadata.task_ids_by_table[table_name]}"
            )
        executor = ParallelPipelineExecutor(
            max_parallel_tasks=worker_limit,
            parallel_execution_enabled=(
                not args.disable_parallel_execution
                and settings.parallel_execution_enabled
            ),
            retry_count=(
                args.retry_count
                if args.retry_count is not None
                else settings.retry_count
            ),
            retry_delay_seconds=(
                args.retry_delay_seconds
                if args.retry_delay_seconds is not None
                else settings.retry_delay_seconds
            ),
            source_connection_details=source_connection_details,
            target_connection_details=target_connection_details,
            validate_connectivity=True,
        )
        task_names = {
            task_id: (
                f"{table_name} -> "
                f"{destinations_by_source[table_name][0]}."
                f"{destinations_by_source[table_name][1]}"
            )
            for table_name, task_id in metadata.task_ids_by_table.items()
        }
        execution_started = time.perf_counter()
        try:
            rows_by_task = executor.execute(
                pipeline_version_id=metadata.pipeline_version_id,
                tenant_id=metadata.tenant_id,
                environment_id=metadata.environment_id,
            )
        except PreExecutionValidationError as exc:
            raise SystemExit(
                "Pre-execution validation failed; no target data was "
                "written and no runtime run was started. Metadata "
                "registration remains committed. "
                f"Details: {exc}"
            ) from None
        except ParallelTaskExecutionError as exc:
            print(
                f"Peak concurrent table workers used: "
                f"{executor.peak_workers_used} "
                f"(configured ceiling: {worker_limit})"
            )
            for task_id, error in sorted(exc.failures.items()):
                print(
                    f"FAILED {task_names.get(task_id, str(task_id))}: "
                    f"{type(error).__name__}: {error}"
                )
            for task_id, rows_written in sorted(exc.completed_rows.items()):
                print(
                    f"SUCCESS {task_names.get(task_id, str(task_id))}: "
                    f"{rows_written} rows written"
                )
            for task_id, reason in sorted(exc.blocked_tasks.items()):
                print(
                    f"BLOCKED {task_names.get(task_id, str(task_id))}: "
                    f"{reason}"
                )
            raise SystemExit(
                "One or more selected tables failed. Runtime pipeline/task "
                "status and errors have been recorded; successful table "
                "transactions may already have committed."
            ) from None
        except LookupError as exc:
            raise SystemExit(
                "Generated metadata could not be resolved; no target data "
                f"was written. {exc}"
            ) from None
        for task_id, rows_written in sorted(rows_by_task.items()):
            duration_seconds = executor.last_task_durations_seconds.get(
                task_id
            )
            duration = (
                f" in {duration_seconds:.2f} seconds"
                if duration_seconds is not None
                else ""
            )
            print(
                f"SUCCESS {task_names.get(task_id, str(task_id))}: "
                f"{rows_written} rows written{duration}"
            )
        total_execution_seconds = time.perf_counter() - execution_started
        table_count = len(rows_by_task)
        print(
            f"Selected-table run complete: {table_count} tables, "
            f"{sum(rows_by_task.values())} rows written. "
            f"Total parallel execution time: "
            f"{total_execution_seconds:.2f} seconds. "
            f"Peak concurrent table workers used: "
            f"{executor.peak_workers_used} "
            f"(configured ceiling: {worker_limit}). "
            "Per-table times are shown above. "
            "runtime.pipeline_run and runtime.task_run were populated."
        )
        if args.reconcile_after_load:
            from scripts.runtime.validate_source_target_row_counts import (
                TableMapping,
                connect_postgres,
                print_report,
                validate_tables,
            )

            mappings = [
                TableMapping(
                    source_schema=table.schema_name,
                    source_table=table.table_name,
                    target_schema=table.destination_schema(target_schema),
                    target_table=table.destination_table_name,
                )
                for table in selected_tables
            ]
            source_count_connection = None
            target_count_connection = None
            try:
                source_count_connection = connect_postgres(
                    source_connection_details
                )
                target_count_connection = connect_postgres(
                    target_connection_details
                )
                print("\nPost-load row-count reconciliation")
                summary = validate_tables(
                    source_count_connection,
                    target_count_connection,
                    mappings,
                    expected_table_count=None,
                )
                print_report(summary)
            finally:
                if source_count_connection is not None:
                    source_count_connection.close()
                if target_count_connection is not None:
                    target_count_connection.close()
            if not summary.passed:
                raise SystemExit(1)
        return


    executor = ParallelPipelineExecutor(
        max_parallel_tasks=(
            args.max_parallel_tasks
            if args.max_parallel_tasks is not None
            else settings.max_parallel_tasks
        ),
        parallel_execution_enabled=(
            False
            if args.disable_parallel_execution
            else settings.parallel_execution_enabled
        ),
        retry_count=(
            args.retry_count
            if args.retry_count is not None
            else settings.retry_count
        ),
        retry_delay_seconds=(
            args.retry_delay_seconds
            if args.retry_delay_seconds is not None
            else settings.retry_delay_seconds
        ),
        source_connection_details=source_connection_details,
        target_connection_details=target_connection_details,
        validate_connectivity=True,
    )
    try:
        rows_by_task = executor.execute(
            pipeline_version_id=args.pipeline_version_id,
            tenant_id=args.tenant_id,
            environment_id=args.environment_id,
        )
    except PreExecutionValidationError as exc:
        raise SystemExit(
            "Pre-execution validation failed; pipeline was not started and "
            "no target data was written. Verify the source and target "
            "connections, tables, and mapped columns, then retry. "
            f"Details: {exc}"
        ) from None
    except LookupError as exc:
        raise SystemExit(
            "Pipeline metadata is incomplete; no target data was written. "
            f"{exc}"
        ) from None
    for task_id, rows_written in sorted(rows_by_task.items()):
        print(f"Task {task_id}: {rows_written} rows written")
    print(
        f"Pipeline complete: {len(rows_by_task)} tasks, "
        f"{sum(rows_by_task.values())} rows written. "
        f"Peak concurrent table workers used: {executor.peak_workers_used} "
        f"(configured ceiling: {executor.max_parallel_tasks})."
    )


def _load_metastore_environment(env_file: Path) -> None:
    """Load metastore settings from a file or the current process environment."""
    if env_file.is_file():
        if not load_dotenv(env_file, override=True):
            raise RuntimeError(
                f"Could not load environment file: {env_file}"
            )
        return

    required_variables = (
        "MDIP_METASTORE_HOST",
        "MDIP_METASTORE_PORT",
        "MDIP_METASTORE_DATABASE",
        "MDIP_METASTORE_USERNAME",
        "MDIP_METASTORE_PASSWORD",
    )
    missing_variables = [
        name for name in required_variables if not os.environ.get(name)
    ]
    if missing_variables:
        raise FileNotFoundError(
            f"Environment file not found: {env_file}. The required "
            "metastore settings are also missing from the process "
            "environment: "
            + ", ".join(missing_variables)
            + ". Provide a valid --env-file or set these variables in "
            "PowerShell before running the CLI."
        )


def _prompt_connection_details(
    role: str,
    details_type: type[RuntimeConnectionDetails],
) -> RuntimeConnectionDetails:
    print(
        f"\nEnter {role} database connection details. "
        "Currently implemented connector: PostgreSQL."
    )
    database_type = input("Database type [PostgreSQL]: ").strip() or "PostgreSQL"
    if database_type.strip().upper() not in {
        "POSTGRES",
        "POSTGRESQL",
    }:
        raise ValueError(
            f"Unsupported {role} database type '{database_type}'. "
            "Currently implemented connector: PostgreSQL."
        )

    host = input("Host: ").strip()
    port_text = input("Port [5432]: ").strip() or "5432"
    try:
        port = int(port_text)
    except ValueError as exc:
        raise ValueError("Database port must be an integer.") from exc
    database_name = input("Database name: ").strip()
    username = input("Username: ").strip()
    password = getpass.getpass("Password (input hidden): ")

    details = details_type(
        database_type=database_type,
        host=host,
        port=port,
        database_name=database_name,
        username=username,
        password=password,
    )
    details.validate()
    return details


def _set_prompted_password(
    environment_variable: str,
    prompt: str,
    environment: dict[str, str],
) -> None:
    password = getpass.getpass(prompt)
    if not password:
        raise ValueError(f"{prompt.rstrip(': ')} must not be empty.")
    environment[environment_variable] = password


def _prompt_table_selection(available_tables, source_row_counts=None):
    from app.runtime.selected_table_executor import SelectedTable

    print("\nSource tables:")
    for index, table in enumerate(available_tables, start=1):
        row_count = (
            source_row_counts.get(table)
            if source_row_counts is not None
            else None
        )
        count_label = (
            f" ({row_count:,} rows)"
            if row_count is not None
            else ""
        )
        print(f"  {index}. {table.qualified_name}{count_label}")
    answer = input(
        "\nSelect table numbers or schema-qualified names separated by "
        "commas, or 'all': "
    ).strip()
    if answer.lower() == "all":
        return list(available_tables)
    if not answer:
        raise ValueError("Select at least one source table.")

    tables_by_name = {
        table.qualified_name.casefold(): table
        for table in available_tables
    }
    selected = []
    selected_names = set()
    for value in answer.split(","):
        selection = value.strip()
        if not selection:
            raise ValueError("Empty table selection is not allowed.")
        try:
            index = int(selection)
        except ValueError:
            table = tables_by_name.get(selection.casefold())
            if table is None:
                raise ValueError(
                    f"Unknown schema-qualified source table "
                    f"{selection!r}; enter one of the listed schema.table "
                    "names or a table number."
                ) from None
        else:
            if not 1 <= index <= len(available_tables):
                raise ValueError(
                    f"Table selection {index} is out of range; choose 1 to "
                    f"{len(available_tables)}."
                )
            table = available_tables[index - 1]
        if table.qualified_name.casefold() in selected_names:
            raise ValueError(
                f"Source table {table.qualified_name} is selected more than "
                "once."
            )
        selected_names.add(table.qualified_name.casefold())
        selected.append(table)
    if not all(isinstance(table, SelectedTable) for table in selected):
        raise TypeError("Unexpected source table discovery result.")
    return selected


def _prompt_worker_limit(default: int) -> int:
    while True:
        value = input(
            "Maximum table workers "
            f"[{default}; enter 1-20]: "
        ).strip()
        if not value:
            return default
        try:
            worker_limit = int(value)
        except ValueError:
            print("Enter a whole number from 1 through 20.")
            continue
        if 1 <= worker_limit <= 20:
            return worker_limit
        print("Worker count must be between 1 and 20.")


def _prompt_positive_integer(label: str, default: int) -> int:
    while True:
        value = input(f"{label} [{default}]: ").strip()
        if not value:
            return default
        try:
            number = int(value)
        except ValueError:
            print(f"{label} must be a whole number greater than zero.")
            continue
        if number > 0:
            return number
        print(f"{label} must be greater than zero.")


def _map_destination_schemas(selected_tables, target_schema_override=None):
    """Mirror each source schema unless one destination schema is requested."""
    return [
        replace(
            table,
            target_schema_name=target_schema_override or table.schema_name,
        )
        for table in selected_tables
    ]


def _prompt_metadata_identity(args):
    return {
        "tenant_code": _prompt_value(args.tenant_code, "Tenant code"),
        "tenant_name": _prompt_value(args.tenant_name, "Tenant name"),
        "project_code": _prompt_value(args.project_code, "Project code"),
        "project_name": _prompt_value(args.project_name, "Project name"),
        "environment_code": _prompt_value(
            args.environment_code,
            "Environment code",
            "DEV",
        ),
        "environment_name": _prompt_value(
            args.environment_name,
            "Environment name",
            "Development",
        ),
        "system_code": _prompt_value(args.system_code, "System code"),
        "system_name": _prompt_value(args.system_name, "System name"),
    }


def _validate_metadata_identity(identity):
    """Normalize metadata codes before target provisioning can make changes."""
    from app.runtime.selected_table_metadata import _code

    labels = {
        "tenant_code": "Tenant code",
        "project_code": "Project code",
        "environment_code": "Environment code",
        "system_code": "System code",
    }
    normalized = identity.copy()
    for field, label in labels.items():
        try:
            normalized[field] = _code(identity[field])
        except ValueError as exc:
            raise ValueError(
                f"{label} must start with a letter after normalization and "
                "contain letters, digits, or underscores. For example, use "
                "'TENANT_1' instead of a code beginning with a digit."
            ) from exc
    return normalized


def _prompt_value(value, label, default=None):
    if value and value.strip():
        return value.strip()
    suffix = f" [{default}]" if default else ""
    entered = input(f"{label}{suffix}: ").strip()
    result = entered or default
    if not result:
        raise ValueError(f"{label} must not be empty.")
    return result


if __name__ == "__main__":
    main()
