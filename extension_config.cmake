# This file is included by DuckDB's build system. It specifies which extension to load
duckdb_extension_load(parquet)
duckdb_extension_load(hudi
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
duckdb_extension_statically_link(parquet hudi)

# Remote catalogs and remote storage go through httpfs
if (NOT EMSCRIPTEN)
  include("${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake")
  duckdb_extension_statically_link(httpfs)
endif()
