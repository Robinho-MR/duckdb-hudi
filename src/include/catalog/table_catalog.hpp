#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {
struct AttachInfo;
struct AttachOptions;

//! A table registered in a catalog: where the data lives and in which format
struct CatalogTableInfo {
	string name;
	//! Table format, e.g. "hudi"
	string format;
	//! Base location of the table data
	string location;
	case_insensitive_map_t<string> properties;
};

//! A source of table locations. Knows nothing about table formats: it only maps (namespace, name) to a
//! location and a format. New catalogs (REST, Hive, Glue, ...) implement this interface and register a factory.
class TableCatalog {
public:
	virtual ~TableCatalog() = default;

	//! Top-level namespaces (schemas)
	virtual vector<string> ListNamespaces(ClientContext &context) = 0;
	//! Names of the tables in a namespace
	virtual vector<string> ListTables(ClientContext &context, const string &ns) = 0;
	//! Resolves a table
	virtual CatalogTableInfo LoadTable(ClientContext &context, const string &ns, const string &name) = 0;
};

typedef unique_ptr<TableCatalog> (*table_catalog_factory_t)(ClientContext &context, const string &path,
                                                            case_insensitive_map_t<Value> &options);

//! Registry of catalog implementations (ATTACH ... (TYPE hudi, CATALOG_TYPE '<name>')) and of the scan function of
//! each table format
class TableCatalogRegistry {
public:
	static void RegisterCatalog(const string &name, table_catalog_factory_t factory);
	static table_catalog_factory_t FindCatalog(const string &name);
	//! Maps a table format to the table function that scans a location of that format
	static void RegisterFormat(const string &format, const string &scan_function);
	static string FindFormatScanFunction(const string &format);
};

//! Catalog type implementations
unique_ptr<TableCatalog> CreateDirectoryCatalog(ClientContext &context, const string &path,
                                                case_insensitive_map_t<Value> &options);
unique_ptr<TableCatalog> CreatePolarisCatalog(ClientContext &context, const string &path,
                                              case_insensitive_map_t<Value> &options);

} // namespace duckdb
