# Incremental Load Project

`incremental_load_cli.py` is the CLI entry point for the governed incremental
APPEND workflow. Choose all source tables or selected tables; every column in
each chosen table is mapped automatically. It reuses the repository's
metadata, connector, and execution services. Connection details, credentials,
mappings, and lifecycle metadata remain metadata-driven.
New catalog bindings use `TABLE/SOURCE` for source datasets and
`TABLE/CURATED` for target datasets when no active binding convention exists
for the selected connection and scope.

## Installation

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```

Configure the metastore and secret environment values. SQL Server requires
Microsoft ODBC Driver 17 or 18; the connector prefers 18 and falls back to 17
when installed. The default CLI scope is
tenant/project/environment `45/45/45` (override with `MDIP_TENANT_ID`,
`MDIP_PROJECT_ID`, and `MDIP_ENVIRONMENT_ID`); the CLI does not prompt for
these values. The approved metadata reference
`env:MDIP_DB_SECRET_SQLSERVER` resolves from `MDIP_DB_SECRET_SQLSERVER`; set
that variable in your local `.env` (replace the `CHANGE_ME` placeholder with
the actual secret) or an approved secret manager, not in source code. The CLI
tests the target connection before table discovery. Configure the secret
before running the CLI; it never prompts for or displays the secret. If the
secret or target connection is unavailable, it stops before attempting table
metadata or mapping creation.

## Execute

Interactive:

```powershell
.\incremental_load\run_incremental_load.cmd
```

Or, using the Python launcher:

```powershell
py -3.14 .\incremental_load\incremental_load_cli.py
```

Argument-based:

```powershell
.\incremental_load\run_incremental_load.cmd `
  --source-connection-id 101 `
  --target-connection-id 103 `
  --source-schema public `
  --target-schema dbo `
  --tables ALL `
  --execute
```

The CLI asks for omitted connection and schema values, discovers tables and
parent-child dependencies, allows table selection, maps all columns, performs
metadata onboarding, refreshes the connections, and prompts before loading.
There is no per-column prompt or `--table-columns` option.
Column compatibility is resolved through `dtype.canonical_datatype`, not by
requiring PostgreSQL and SQL Server native datatype IDs to match. Numeric
columns must fit the target precision and scale, and character columns may
widen to a Unicode target only when its capacity is sufficient. Unsupported or
potentially lossy pairs stop onboarding with a field-specific error.

## Module Interaction

- `cli.py`: interactive workflow and governed runtime delegation
- `config.py`: typed execution configuration
- `connections.py`: dynamic metadata resolution and connection tests
- `metadata.py`: table and column discovery
- `datatype_mapping.py`: canonical source-to-SQL Server type mapping
- `dependencies.py`: parent-child graph discovery and validation
- `schema.py`: mandatory watermark placement and validation
- `append_loader.py`: append-only historical version executor
- `extraction.py`: batched extraction
- `parallel.py`: bounded worker sizing
- `logging_config.py` and `exceptions.py`: structured operational handling

The mandatory `Last_Modified_Date` column is DATETIME2, defaults to
`CURRENT_TIMESTAMP`, and is always the final target column. Watermark filtering
uses the existing checkpoint and source primary-key tie-breaker behavior.
