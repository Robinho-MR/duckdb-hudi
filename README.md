# duckdb-hudi

A DuckDB extension for reading [Apache Hudi](https://hudi.apache.org/) tables (table versions 6 and 8, COW and MOR).

```sql
LOAD hudi;
SELECT * FROM hudi_scan('path/to/hudi_table');                                  -- snapshot query
SELECT * FROM hudi_scan('path/to/hudi_table', as_of := '2026-01-01 00:00:00');  -- time travel
SELECT * FROM hudi_scan('path/to/hudi_table', query_type := 'read_optimized');  -- base files only
SELECT * FROM hudi_scan('path/to/hudi_table', query_type := 'incremental',
                        begin_instant := '20260101000000000');                  -- changes after an instant
SELECT * FROM hudi_timeline('path/to/hudi_table');
SELECT * FROM hudi_file_slices('path/to/hudi_table');
SELECT * FROM hudi_table_info('path/to/hudi_table');
```

## Attaching a directory of tables

```sql
ATTACH 'path/to/warehouse' AS h (TYPE hudi);   -- warehouse/<table>/ and warehouse/<schema>/<table>/
SELECT * FROM h.my_table;
SELECT * FROM h.my_schema.other_table;
```

### Polaris catalog

```sql
ATTACH 'my_warehouse' AS p (TYPE hudi, CATALOG_TYPE 'polaris', ENDPOINT 'https://polaris.example.com',
                            CLIENT_ID '...', CLIENT_SECRET '...');   -- or TOKEN '...'
SELECT * FROM p.my_namespace.my_table;
```

Tables registered as Polaris *generic tables* with format `hudi` are listed and resolved to their `base-location`.
Options: `ENDPOINT`, `TOKEN`, `CLIENT_ID`/`CLIENT_SECRET`, `OAUTH2_SERVER_URI`, `OAUTH2_SCOPE`, `POLARIS_REALM`.
`scripts/mock_polaris.py` is a small mock server used by `test/sql/hudi_polaris.test` (set `HUDI_POLARIS_ENDPOINT`).

### Pluggable catalogs

Catalogs are separated from the table format: a catalog implements `TableCatalog` (`src/include/catalog/table_catalog.hpp`:
list namespaces, list tables, resolve a table to a location and a format) and is registered by name with
`TableCatalogRegistry::RegisterCatalog`. Formats are registered with `RegisterFormat(format, scan_function)`. The ATTACH
glue (`hudi_storage.cpp`) only turns catalog tables into views over the scan function of their format, so catalogs and
formats can move into separate extensions.

## Features

- Snapshot, read-optimized and incremental queries, time travel (`as_of`)
- Merge-on-read: Avro and Parquet log blocks, delete blocks, rollbacks, event-time and commit-time ordering
- Replace commits (clustering, insert_overwrite, delete_partition), schema evolution, dropped partition columns
- Partition pruning (also for merge-on-read) and Parquet min/max pruning

## Not yet supported

Metadata table / column-stats pruning, CDC queries, HFile log blocks, writes, merging logs of tables without meta fields.

## Testing

Tests compare `hudi_scan` against results Spark returned for the same tables (`data/hudi`).
The tables are generated with `scripts/generate_test_tables*.py` (PySpark 3.5 + Hudi bundles).

```
make reldebug BUILD_UNITTESTS=1
build/reldebug/test/unittest --test-dir . "test/sql/hudi*"
```
