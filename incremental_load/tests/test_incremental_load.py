from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.connectors.sqlserver.adapter import SQLServerConnector
from app.connectors.postgres.adapter import PostgreSQLConnector
from app.credentials.providers.demo import (
    DemoSecretProvider,
    MissingSecretEnvironmentVariableError,
)
from incremental_load.datatype_mapping import map_sqlserver_type
from incremental_load.datatype_mapping import map_sqlserver_canonical_type
from incremental_load.datatype_mapping import map_postgresql_canonical_type
from incremental_load.dependencies import (
    add_required_parents,
    dependency_batches,
    parent_first_order,
)
from incremental_load.incremental_load_cli import build_parser
from incremental_load import incremental_load_cli
from incremental_load.incremental_load_cli import (
    _apply_default_scope,
    _match_target_table_name,
    _prompt_for_source_connection,
    _refresh_connections,
    _resolve_tenant_project_environment_scope,
    _select_all_columns,
    _validate_connection_types,
)
from incremental_load.schema import ensure_watermark, validate_watermark_last


def test_demo_provider_resolves_approved_sqlserver_env_reference(monkeypatch):
    monkeypatch.setenv("MDIP_DB_SECRET_SQLSERVER", "unit-test-secret")
    assert (
        DemoSecretProvider().get_secret("env:MDIP_DB_SECRET_SQLSERVER")
        == "unit-test-secret"
    )


def test_sqlserver_driver_selection_uses_installed_driver():
    assert SQLServerConnector._resolve_odbc_driver(
        None,
        ["SQL Server", "ODBC Driver 17 for SQL Server"],
    ) == "ODBC Driver 17 for SQL Server"


def test_sqlserver_driver_selection_reports_missing_driver():
    with pytest.raises(RuntimeError, match="No supported Microsoft SQL Server ODBC driver"):
        SQLServerConnector._resolve_odbc_driver(None, ["SQL Server"])


@pytest.mark.parametrize(
    ("source_code", "target_code"),
    [
        ("POSTGRESQL_CONNECTOR", "POSTGRESQL_CONNECTOR"),
        ("POSTGRESQL_CONNECTOR", "SQL_SERVER_CONNECTOR"),
        ("SQL_SERVER_CONNECTOR", "POSTGRESQL_CONNECTOR"),
        ("SQL_SERVER_CONNECTOR", "SQL_SERVER_CONNECTOR"),
    ],
)
def test_incremental_cli_accepts_registered_connector_pairings(
    source_code,
    target_code,
):
    source = SimpleNamespace(connector_code=source_code, connection_id=101)
    target = SimpleNamespace(connector_code=target_code, connection_id=103)

    _validate_connection_types(source, target)


def test_incremental_cli_rejects_unsupported_connector_pair():
    source = SimpleNamespace(
        connector_code="MYSQL_CONNECTOR",
        connection_id=101,
    )
    target = SimpleNamespace(
        connector_code="SQL_SERVER_CONNECTOR",
        connection_id=103,
    )
    with pytest.raises(ValueError, match="registered PostgreSQL and SQL Server"):
        _validate_connection_types(source, target)


def test_target_table_match_reuses_case_insensitive_existing_name():
    assert _match_target_table_name(
        "Account_Type",
        ["account_type", "branch"],
    ) == "account_type"
    assert _match_target_table_name(
        "Branch",
        ["Branch", "branch"],
    ) == "Branch"


def test_target_table_match_rejects_ambiguous_case_insensitive_names():
    with pytest.raises(LookupError, match="Multiple target tables match"):
        _match_target_table_name(
            "Branch",
            ["branch", "BRANCH"],
        )


def test_scope_uses_environment_values_without_hardcoded_defaults(monkeypatch):
    for name in (
        "MDIP_TENANT_ID",
        "MDIP_PROJECT_ID",
        "MDIP_ENVIRONMENT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    args = SimpleNamespace(
        tenant_id=None,
        project_id=None,
        environment_id=None,
    )

    _apply_default_scope(args)

    assert (args.tenant_id, args.project_id, args.environment_id) == (
        None,
        None,
        None,
    )
    monkeypatch.setenv("MDIP_TENANT_ID", "7")
    monkeypatch.setenv("MDIP_PROJECT_ID", "8")
    monkeypatch.setenv("MDIP_ENVIRONMENT_ID", "9")
    _apply_default_scope(args)
    assert (args.tenant_id, args.project_id, args.environment_id) == (7, 8, 9)


def test_canonical_datatype_drives_sqlserver_column_type():
    mapped = map_sqlserver_canonical_type(
        {
            "column_name": "branch_name",
            "data_type": "text",
            "character_maximum_length": None,
        },
        canonical_code="TEXT",
        family_code="CHARACTER_LOB",
    )

    assert mapped["data_type"] == "NVARCHAR"
    assert mapped["character_maximum_length"] == -1


def test_datetime_ntz_canonical_maps_to_sqlserver_datetime2():
    mapped = map_sqlserver_canonical_type(
        {
            "column_name": "Last_Modified_Date",
            "data_type": "timestamp without time zone",
            "datetime_precision": 6,
        },
        canonical_code="DATETIME_NTZ",
        family_code="DATE_TIME",
    )

    assert mapped["data_type"] == "DATETIME2"
    assert SQLServerConnector._target_column_type(
        mapped["data_type"],
        mapped,
    ) == "DATETIME2(6)"


def test_source_column_target_mapping_uses_canonical_catalog(monkeypatch):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.__enter__.return_value = connection
    cursor.fetchall.return_value = [(17, "TEXT", "CHARACTER_LOB")]
    monkeypatch.setattr(
        incremental_load_cli,
        "get_metastore_connection",
        lambda: context,
    )
    monkeypatch.setattr(
        incremental_load_cli,
        "resolve_platform_id",
        lambda _cursor, _connector_id: 3,
    )
    monkeypatch.setattr(
        incremental_load_cli,
        "resolve_native_datatype_id",
        lambda _cursor, _platform_id, _type_name: 17,
    )
    source_connector = SimpleNamespace(
        metadata=SimpleNamespace(connector_id=5)
    )
    target_connector = SimpleNamespace(
        metadata=SimpleNamespace(connector_code="SQL_SERVER_CONNECTOR")
    )

    mapped = incremental_load_cli._map_source_columns_by_canonical_datatype(
        source_connector,
        [
            {
                "column_name": "branch_name",
                "data_type": "text",
                "character_maximum_length": None,
            }
        ],
        target_connector,
    )

    assert "dtype.canonical_datatype" in cursor.execute.call_args.args[0]
    assert mapped[0]["data_type"] == "NVARCHAR"
    assert mapped[0]["character_maximum_length"] == -1


def test_postgresql_target_mapping_uses_canonical_temporal_type():
    mapped = map_postgresql_canonical_type(
        {
            "column_name": "Last_Modified_Date",
            "data_type": "datetime2",
            "datetime_precision": 6,
        },
        canonical_code="DATETIME_NTZ",
        family_code="DATE_TIME",
    )

    assert mapped["data_type"] == "timestamp without time zone"
    assert PostgreSQLConnector._target_column_type(
        mapped["data_type"],
        mapped,
    ) == "TIMESTAMP(6)"


def test_source_column_mapping_uses_postgresql_target_canonical_type(monkeypatch):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.__enter__.return_value = connection
    cursor.fetchall.return_value = [(17, "TEXT", "CHARACTER_LOB")]
    monkeypatch.setattr(
        incremental_load_cli,
        "get_metastore_connection",
        lambda: context,
    )
    monkeypatch.setattr(
        incremental_load_cli,
        "resolve_platform_id",
        lambda _cursor, _connector_id: 3,
    )
    monkeypatch.setattr(
        incremental_load_cli,
        "resolve_native_datatype_id",
        lambda _cursor, _platform_id, _type_name: 17,
    )
    source_connector = SimpleNamespace(
        metadata=SimpleNamespace(connector_id=5)
    )
    target_connector = SimpleNamespace(
        metadata=SimpleNamespace(connector_code="POSTGRESQL_CONNECTOR")
    )

    mapped = incremental_load_cli._map_source_columns_by_canonical_datatype(
        source_connector,
        [{"column_name": "description", "data_type": "nvarchar"}],
        target_connector,
    )

    assert mapped[0]["data_type"] == "TEXT"
    assert PostgreSQLConnector._target_column_type(
        mapped[0]["data_type"],
        mapped[0],
    ) == "TEXT"


def test_postgres_upsert_counts_inserts_updates_and_stale_rows():
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(True,), (False,), None]
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    connector = object.__new__(PostgreSQLConnector)
    connector._connection = connection

    result = connector.upsert_batch(
        target_schema="public",
        target_table="customer",
        column_names=["customer_id", "name", "Last_Modified_Date"],
        rows=[
            (1, "new", "2026-01-03T00:00:00"),
            (2, "changed", "2026-01-03T00:00:00"),
            (3, "stale", "2026-01-01T00:00:00"),
        ],
        primary_key_columns=["customer_id"],
        watermark_column="Last_Modified_Date",
    )

    assert result == (1, 1, 1)
    assert cursor.execute.call_count == 3
    statement = cursor.execute.call_args.args[0].as_string(None)
    assert "ON CONFLICT" in statement
    assert '"public"."customer"."Last_Modified_Date" <= EXCLUDED.' in statement


def test_canonical_numeric_mapping_preserves_precision_and_scale():
    mapped = map_sqlserver_canonical_type(
        {
            "column_name": "amount",
            "data_type": "numeric",
            "numeric_precision": 14,
            "numeric_scale": 3,
        },
        canonical_code="PG_NUMERIC",
        family_code="EXACT_NUMERIC",
    )

    assert mapped["data_type"] == "DECIMAL"
    assert mapped["numeric_precision"] == 14
    assert mapped["numeric_scale"] == 3


def test_source_connection_prompt_selects_tenant_before_source_id(monkeypatch, capsys):
    args = SimpleNamespace(tenant_id=None, source_connection_id=None)

    class ConnectionService:
        @staticmethod
        def list_tenant_connection_profiles():
            return [
                (7, 101, "Customer Source", "SOURCE"),
                (7, 102, "Customer Target", "TARGET"),
                (8, 201, "Shared Warehouse", "BOTH"),
            ]

    answers = iter(["7", "101"])
    monkeypatch.setattr("builtins.input", lambda _prompt: next(answers))

    _prompt_for_source_connection(args, ConnectionService())

    assert args.tenant_id == 7
    assert args.source_connection_id == 101
    output = capsys.readouterr().out
    assert "Connection Name" in output
    assert "Customer Source" in output


def test_source_connection_prompt_rejects_target_role(monkeypatch):
    args = SimpleNamespace(tenant_id=7, source_connection_id=None)

    class ConnectionService:
        @staticmethod
        def list_tenant_connection_profiles():
            return [(7, 102, "Customer Target", "TARGET")]

    with pytest.raises(LookupError, match="no SOURCE or BOTH"):
        _prompt_for_source_connection(args, ConnectionService())


def test_tenant_scope_resolves_project_and_environment(monkeypatch):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.__enter__.return_value = connection
    cursor.fetchall.side_effect = [[(81,)], [(91,)]]
    monkeypatch.setattr(
        incremental_load_cli,
        "get_metastore_connection",
        lambda: context,
    )
    args = SimpleNamespace(
        tenant_id=7,
        project_id=None,
        environment_id=None,
    )

    _resolve_tenant_project_environment_scope(args)

    assert args.project_id == 81
    assert args.environment_id == 91


def test_tenant_scope_rejects_project_from_another_tenant(monkeypatch):
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    context = MagicMock()
    context.__enter__.return_value = connection
    cursor.fetchall.side_effect = [[(81,)], [(91,)]]
    monkeypatch.setattr(
        incremental_load_cli,
        "get_metastore_connection",
        lambda: context,
    )
    args = SimpleNamespace(
        tenant_id=7,
        project_id=82,
        environment_id=91,
    )

    with pytest.raises(ValueError, match="does not belong to tenant"):
        _resolve_tenant_project_environment_scope(args)


def test_cli_automatically_maps_all_source_columns():
    columns = [
        {"column_name": "id", "data_type": "integer", "ordinal_no": 1},
        {"column_name": "description", "data_type": "text", "ordinal_no": 2},
        {
            "column_name": "Last_Modified_Date",
            "data_type": "timestamp without time zone",
            "ordinal_no": 3,
        },
    ]

    mapped = _select_all_columns("orders", columns, ["id"])

    assert [column["column_name"] for column in mapped] == [
        "id",
        "description",
        "Last_Modified_Date",
    ]


def test_refresh_connections_connects_and_closes_source_and_target():
    class Connector:
        def __init__(self):
            self.connected = False
            self.closed = False

        def connect(self):
            self.connected = True

    source_connector = Connector()
    target_connector = Connector()

    class Executor:
        source_connection_id = 102
        target_connection_id = 103

        class Resolver:
            def resolve(self, connection_id):
                return {
                    102: source_connector,
                    103: target_connector,
                }[connection_id]

        _connection_resolver = Resolver()

        @staticmethod
        def _close_connector(connector, role):
            assert role in {"source", "target"}
            connector.closed = True

    _refresh_connections(Executor())

    assert source_connector.connected
    assert target_connector.connected
    assert source_connector.closed
    assert target_connector.closed


def test_connection_refresh_does_not_prompt_for_missing_secret():
    class Connector:
        def connect(self):
            raise MissingSecretEnvironmentVariableError(
                "MDIP_DB_SECRET_SQLSERVER"
            )

    connector = Connector()

    class Executor:
        source_connection_id = 102
        target_connection_id = 103

        class Resolver:
            def resolve(self, connection_id):
                assert connection_id in {102, 103}
                return connector

        _connection_resolver = Resolver()

    with pytest.raises(
        MissingSecretEnvironmentVariableError,
        match="MDIP_DB_SECRET_SQLSERVER",
    ):
        _refresh_connections(Executor())


def test_postgres_integer_maps_to_sqlserver_int():
    assert map_sqlserver_type({"data_type": "integer"}) == "INT"


def test_watermark_is_appended_last():
    columns = ensure_watermark([
        {"column_name": "id", "data_type": "integer", "ordinal_no": 1},
    ])
    validate_watermark_last(columns)
    assert columns[-1]["column_name"] == "Last_Modified_Date"


def test_parent_is_added_before_execution():
    selected = add_required_parents(
        ["orders"],
        {"orders": {"customers"}},
        interactive=False,
    )
    assert "customers" in selected


def test_parent_precedes_child():
    result = parent_first_order(
        ["orders", "customers"],
        {"orders": {"customers"}},
    )
    assert result.index("customers") < result.index("orders")


def test_independent_tables_share_batches_and_parents_precede_children():
    batches = dependency_batches(
        ["orders", "customers", "products", "order_items"],
        {
            "orders": {"customers"},
            "order_items": {"orders", "products"},
        },
    )

    assert batches == [
        ["customers", "products"],
        ["orders"],
        ["order_items"],
    ]


def test_incremental_cli_accepts_a_worker_limit():
    parser = build_parser()

    assert parser.parse_args([]).max_workers == 4
    assert parser.parse_args(["--max-workers", "6"]).max_workers == 6
    assert parser.parse_args(
        ["--disable-parallel-execution"]
    ).disable_parallel_execution


@pytest.mark.parametrize(
    ("parallel_enabled", "expected_workers"),
    [(True, 4), (False, 1)],
)
def test_incremental_dependency_batches_use_configured_parallelism(
    monkeypatch,
    parallel_enabled,
    expected_workers,
):
    calls = []

    def fake_execute_parallel(items, operation, *, workers):
        calls.append((items, workers))
        return [operation(item) for item in items]

    monkeypatch.setattr(
        incremental_load_cli,
        "execute_parallel",
        fake_execute_parallel,
    )

    results = list(
        incremental_load_cli._execute_dependency_batches(
            ["child", "independent", "parent"],
            {"child": {"parent"}},
            lambda table: ([table], 0, True),
            workers=4,
            parallel_enabled=parallel_enabled,
        )
    )

    assert calls == [
        (["independent", "parent"], expected_workers),
        (["child"], expected_workers),
    ]
    assert [result[0] for result in results] == [
        ["independent"],
        ["parent"],
        ["child"],
    ]
