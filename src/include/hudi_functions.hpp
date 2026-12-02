#pragma once

#include "duckdb.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {
class ExtensionLoader;

struct HudiFunctions {
	static void Register(ExtensionLoader &loader);
	//! hudi_scan(path, ...)
	static TableFunction GetScanFunction();
	//! hudi_timeline / hudi_file_slices / hudi_table_info
	static void RegisterMetadataFunctions(ExtensionLoader &loader);
	//! hudi_parquet_scan: base file scan with partition pruning (internal)
	static void RegisterParquetScan(ExtensionLoader &loader);
	//! ATTACH 'dir' (TYPE hudi): the Hudi tables below a directory as views
	static void RegisterStorage(ExtensionLoader &loader);
	//! hudi_log_records: merged log file records of file slices
	static void RegisterLogFunctions(ExtensionLoader &loader);
};

//! Normalizes a user supplied instant (yyyy-MM-dd[ HH:mm:ss[.SSS]] or yyyyMMddHHmmss[SSS]) to the Hudi instant format
string HudiNormalizeInstant(const string &input, bool end_of_range);

} // namespace duckdb
