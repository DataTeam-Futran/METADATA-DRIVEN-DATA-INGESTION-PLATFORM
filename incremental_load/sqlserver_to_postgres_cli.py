"""CLI entry point for SQL Server to PostgreSQL incremental loads."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Any

from psycopg.errors import ConnectionTimeout

if __package__ in (None, ""):
    project_root = str(Path(__file__).resolve().parents[1])
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

from app.services.connection_service import ConnectionService
from incremental_load import incremental_load_cli


ConnectionProfile = tuple[int, int, str, str]


def _show_connection_options(profiles: list[ConnectionProfile]) -> None:
    print("\nTENANT AND CONNECTION OPTIONS")
    for line in incremental_load_cli.incremental_cli._format_table(
        ["Tenant ID", "Connection ID", "Connection Name", "Connection Role"],
        [
            [str(tenant), str(connection), name, role]
            for tenant, connection, name, role in profiles
        ],
    ):
        print(line)


def _select_connection_id(
    args: Any,
    *,
    attribute: str,
    label: str,
    profiles: list[ConnectionProfile],
    allowed_roles: set[str],
) -> tuple[int, ConnectionProfile]:
    selected_id = getattr(args, attribute)
    if selected_id is None:
        while True:
            try:
                answer = input(f"{label} connection ID: ").strip()
            except (EOFError, OSError) as exc:
                raise ValueError(f"{label} connection ID is required.") from exc
            try:
                selected_id = int(answer)
            except ValueError:
                print("Enter a valid connection ID.")
                continue
            profile = next(
                (item for item in profiles if item[1] == selected_id),
                None,
            )
            if profile is not None and profile[3].strip().upper() in allowed_roles:
                setattr(args, attribute, selected_id)
                return selected_id, profile
            expected = (
                "SOURCE or BOTH"
                if "SOURCE" in allowed_roles
                else "TARGET or BOTH"
            )
            print(f"Select a {expected} connection ID from the options above.")

    profile = next(
        (item for item in profiles if item[1] == selected_id),
        None,
    )
    expected_roles = {role.upper() for role in allowed_roles}
    if profile is None or profile[3].strip().upper() not in expected_roles:
        expected = (
            "SOURCE or BOTH"
            if "SOURCE" in allowed_roles
            else "TARGET or BOTH"
        )
        raise ValueError(
            f"{label} connection ID {selected_id} must have role {expected}."
        )
    return int(selected_id), profile


def _validate_connection_pair(
    args: Any,
    connection_service: ConnectionService,
    profiles: list[ConnectionProfile],
) -> int:
    source_id, source_profile = _select_connection_id(
        args,
        attribute="source_connection_id",
        label="Source",
        profiles=profiles,
        allowed_roles={"SOURCE", "BOTH"},
    )
    target_id, target_profile = _select_connection_id(
        args,
        attribute="target_connection_id",
        label="Target",
        profiles=profiles,
        allowed_roles={"TARGET", "BOTH"},
    )

    source_tenant = source_profile[0]
    target_tenant = target_profile[0]
    if source_tenant != target_tenant:
        raise ValueError(
            "Source and target connections must belong to the same tenant; "
            f"got {source_tenant} and {target_tenant}."
        )
    if args.tenant_id is not None and args.tenant_id != source_tenant:
        raise ValueError(
            f"Tenant ID {args.tenant_id} does not match the selected "
            f"connections' tenant {source_tenant}."
        )

    source_metadata = connection_service.get_connection_metadata(source_id)
    target_metadata = connection_service.get_connection_metadata(target_id)
    source_family = incremental_load_cli._database_family(
        source_metadata.connector_code
    )
    target_family = incremental_load_cli._database_family(
        target_metadata.connector_code
    )
    if (source_family, target_family) != ("SQL_SERVER", "POSTGRESQL"):
        raise ValueError(
            "This CLI requires a SQL Server source and PostgreSQL target. "
            f"Received {source_metadata.connector_code!r} -> "
            f"{target_metadata.connector_code!r}."
        )

    return source_tenant


def _prompt_schema(args: Any, attribute: str, label: str) -> str:
    schema = getattr(args, attribute)
    if schema is not None:
        schema = schema.strip()
    while not schema:
        try:
            schema = input(f"{label} schema: ").strip()
        except (EOFError, OSError) as exc:
            raise ValueError(f"{label} schema is required.") from exc
    setattr(args, attribute, schema)
    return schema


def _delegate_arguments(
    original: list[str],
    args: Any,
    tenant_id: int,
) -> list[str]:
    delegated = list(original)
    for option, value in (
        ("--source-connection-id", args.source_connection_id),
        ("--target-connection-id", args.target_connection_id),
        ("--source-schema", args.source_schema),
        ("--target-schema", args.target_schema),
        ("--tenant-id", tenant_id),
    ):
        if not any(
            token == option or token.startswith(option + "=")
            for token in delegated
        ):
            delegated.extend((option, str(value)))
    return delegated


def main(argv: list[str] | None = None) -> int:
    original = list(sys.argv[1:] if argv is None else argv)
    parser = incremental_load_cli.build_parser()
    parser.prog = "sqlserver_to_postgres_cli.py"
    parser.description = (
        "Run governed incremental UPSERT loads from SQL Server to PostgreSQL."
    )
    args = parser.parse_args(original)

    connection_service = ConnectionService()
    try:
        profiles = connection_service.list_tenant_connection_profiles()
    except ConnectionTimeout:
        parser.exit(
            1,
            "error: timed out connecting to the PostgreSQL metastore. "
            "Check its configured host and port, database availability, "
            "VPN, and firewall access, then retry.\n",
        )
    if not profiles:
        parser.error("No active tenant connection profiles were found.")

    try:
        _show_connection_options(profiles)
        tenant_id = _validate_connection_pair(
            args,
            connection_service,
            profiles,
        )
        _prompt_schema(args, "source_schema", "Source")
        _prompt_schema(args, "target_schema", "Target")
    except (LookupError, ValueError) as exc:
        parser.error(str(exc))

    delegated = _delegate_arguments(original, args, tenant_id)
    cli_path = Path(__file__).resolve().with_name("incremental_load_cli.py")
    result = subprocess.run(
        [sys.executable, str(cli_path), *delegated],
        cwd=Path(__file__).resolve().parents[1],
        check=False,
    )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
