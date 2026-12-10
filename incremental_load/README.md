# Incremental Load Project

`incremental_load_cli.py` is the CLI entry point for the governed incremental
UPSERT workflow. Choose all source tables or selected tables; every column in
each chosen table is mapped automatically. It reuses the repository's
metadata, connector, and execution services. Connection details, credentials,
mappings, and lifecycle metadata remain metadata-driven.
The CLI supports any source/target pairing between its registered PostgreSQL
and SQL Server connectors, including same-database-family transfers. The
target connector determines canonical-to-physical datatype mapping and
executes watermark-aware UPSERTs. Other database families require a registered
connector and canonical datatype mapping before they can be used.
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
when installed. The CLI resolves tenant, project, and environment from active
connection bindings when possible. Otherwise it uses the corresponding
`MDIP_TENANT_ID`, `MDIP_PROJECT_ID`, and `MDIP_ENVIRONMENT_ID` values or prompts
for missing scope values, avoiding assumptions that IDs are `45/45/45`. The
approved metadata reference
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

Interactive table selection, metadata preparation, and load confirmation:

```powershell
.\incremental_load\run_incremental_load.cmd
```

When a source connection ID is omitted, the CLI displays tenant IDs, connection
IDs, and connection roles from the `conn.connection_profile` / `sec.tenant`
join, then prompts for the tenant and a SOURCE/BOTH connection. The CLI asks
for omitted target connection and schema values, discovers tables and
parent-child dependencies, then asks whether to load all tables or select
tables. It refreshes both connections, prepares target tables and metadata
without loading source data, refreshes connections after metadata preparation,
and asks for Y/N confirmation before loading.
`--source-schema` is the database schema, not the database name (for example,
SQL Server database `Source_db` may contain schema `dbo`). For an existing
target table, the CLI prefers an exact name and otherwise reuses a unique
case-insensitive name match; if none exists, it prepares a target table using
the source table name.
Independent tables are loaded concurrently up to `--max-workers` (default 4);
tables with foreign-key dependencies remain parent-first. Increase the worker
limit cautiously to match source and target connection capacity; the accepted
range is 1-20, and effective concurrency is also capped by available CPU and
database connection capacity. Use `--disable-parallel-execution` to load
dependency-ready tables sequentially without disabling row chunking.
`--batch-size` controls rows fetched and written per incremental source batch
(default 1,000).
Passing `--tables` skips the interactive table-scope question; passing
`--execute` explicitly confirms execution without the final Y/N prompt.
There is no per-column prompt or `--table-columns` option.
Column compatibility is resolved through `dtype.canonical_datatype`, not by
requiring PostgreSQL and SQL Server native datatype IDs to match. Numeric
columns must fit the target precision and scale, and character columns may
widen only when the target can hold their values. Unsupported or potentially
lossy pairs stop onboarding with a field-specific error. Target column
definitions are prepared from canonical datatype codes and families rather
than translating source-native datatype names directly.

## Module Interaction

- `cli.py`: interactive workflow and governed runtime delegation
- `config.py`: typed execution configuration
- `connections.py`: dynamic metadata resolution and connection tests
- `metadata.py`: table and column discovery
- `datatype_mapping.py`: canonical source-to-SQL Server/PostgreSQL type mappings
- `dependencies.py`: parent-child graph discovery and validation
- `schema.py`: mandatory watermark placement and validation
- `append_loader.py`: append-only historical version executor for append-mode callers
- `extraction.py`: batched extraction
- `parallel.py`: bounded worker sizing
- `logging_config.py` and `exceptions.py`: structured operational handling

The mandatory `Last_Modified_Date` column is used as the change watermark.
Rows are read from the saved checkpoint to a source snapshot, then inserted or
updated in place at the target using the source primary key. The source value
continues to drive extraction and checkpointing; UPSERT targets stamp
`Last_Modified_Date` with the target database's current UTC time on inserts and
updates. The target primary key does not include the watermark.
