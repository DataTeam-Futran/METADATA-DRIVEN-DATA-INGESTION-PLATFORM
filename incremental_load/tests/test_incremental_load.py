from types import SimpleNamespace

import pytest

from app.connectors.sqlserver.adapter import SQLServerConnector
from app.credentials.providers.demo import (
    DemoSecretProvider,
    MissingSecretEnvironmentVariableError,
)
from incremental_load.datatype_mapping import map_sqlserver_type
from incremental_load.dependencies import add_required_parents, parent_first_order
from incremental_load.incremental_load_cli import (
    _apply_default_scope,
    _preflight_target_connection,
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


def test_non_postgres_source_connection_is_rejected():
    source = SimpleNamespace(
        connector_code="SQL_SERVER_CONNECTOR",
        connection_id=101,
    )
    target = SimpleNamespace(
        connector_code="SQL_SERVER_CONNECTOR",
        connection_id=103,
    )
    with pytest.raises(ValueError, match="source connection is not PostgreSQL"):
        _validate_connection_types(source, target)


def test_scope_defaults_are_applied_without_scope_prompts(monkeypatch):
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

    assert (args.tenant_id, args.project_id, args.environment_id) == (45, 45, 45)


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


def test_target_preflight_connects_and_closes():
    class Connector:
        def __init__(self):
            self.connected = False
            self.closed = False

        def connect(self):
            self.connected = True

    connector = Connector()

    class Executor:
        target_connection_id = 103

        class Resolver:
            def resolve(self, connection_id):
                assert connection_id == 103
                return connector

        _connection_resolver = Resolver()

        @staticmethod
        def _close_connector(target, role):
            assert target is connector
            assert role == "target"
            target.closed = True

    _preflight_target_connection(Executor())

    assert connector.connected
    assert connector.closed


def test_target_preflight_does_not_prompt_for_missing_secret():
    class Connector:
        def connect(self):
            raise MissingSecretEnvironmentVariableError(
                "MDIP_DB_SECRET_SQLSERVER"
            )

    connector = Connector()

    class Executor:
        target_connection_id = 103

        class Resolver:
            def resolve(self, connection_id):
                assert connection_id == 103
                return connector

        _connection_resolver = Resolver()

    with pytest.raises(
        MissingSecretEnvironmentVariableError,
        match="MDIP_DB_SECRET_SQLSERVER",
    ):
        _preflight_target_connection(Executor())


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
