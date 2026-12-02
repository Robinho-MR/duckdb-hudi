# duckdb-hudi

A DuckDB extension for reading [Apache Hudi](https://hudi.apache.org/) tables.

```sql
LOAD hudi;
SELECT * FROM hudi_scan('path/to/hudi_table');
SELECT * FROM hudi_scan('path/to/hudi_table', as_of := '2026-01-01 00:00:00');
SELECT * FROM hudi_timeline('path/to/hudi_table');
SELECT * FROM hudi_file_slices('path/to/hudi_table');
SELECT * FROM hudi_table_info('path/to/hudi_table');
```

Test tables are generated with Spark + the Hudi bundle (`scripts/generate_test_tables.py`).
