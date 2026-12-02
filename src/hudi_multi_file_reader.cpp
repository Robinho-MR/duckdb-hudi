#include "hudi_multi_file_reader.hpp"

#include "hudi_avro.hpp"
#include "hudi_functions.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"

namespace duckdb {

HudiMultiFileList::HudiMultiFileList(ClientContext &context, const string &path_p) : path(path_p) {
	table = make_shared_ptr<HudiTable>(context, path);
}

static string EscapePartitionValue(const string &value) {
	string result;
	for (auto c : value) {
		if (c == '%' || c == '/' || c == '=') {
			result += StringUtil::Format("%%%02X", static_cast<uint8_t>(c));
		} else {
			result += c;
		}
	}
	return result;
}

void HudiMultiFileList::Bind(ClientContext &context, const HudiScanOptions &options, vector<LogicalType> &types,
                             vector<Identifier> &names) {
	auto &config = table->Config();
	partition_fields = table->PartitionPathsMatchColumns() ? config.PartitionFields() : vector<string>();
	hive_style = StringUtil::CIEquals(config.Get("hoodie.datasource.write.hive_style_partitioning", "false"), "true");

	auto schema_json = table->LatestFullSchema(context, options.as_of);
	if (schema_json.empty() && table->LatestInstant(options.as_of).empty()) {
		throw InvalidInputException("hudi_scan: table '%s' has no completed commit%s", path,
		                            options.as_of.empty() ? string() : " as of " + options.as_of);
	}
	if (schema_json.empty()) {
		throw InvalidInputException("hudi_scan: cannot determine the table schema from the commit metadata");
	}
	auto schema = AvroSchema::Parse(schema_json);
	for (auto &field : schema->fields) {
		names.emplace_back(field.name);
		types.push_back(field.schema->ToLogicalType());
	}

	bool read_optimized = options.query_type != "snapshot";
	auto slices = table->GetFileSlices(context, options.as_of);
	unordered_map<string, idx_t> partition_index;
	for (auto &slice : slices) {
		if (slice.base_path.empty()) {
			continue;
		}
		if (options.skip_log_slices && !slice.logs.empty()) {
			continue;
		}
		(void)read_optimized;
		if (!options.begin_instant.empty()) {
			auto latest = slice.base_instant;
			for (auto &log : slice.logs) {
				latest = MaxValue(latest, log.instant);
			}
			if (latest <= options.begin_instant) {
				continue;
			}
		}
		auto entry = partition_index.find(slice.partition);
		if (entry == partition_index.end()) {
			entry = partition_index.emplace(slice.partition, partitions.size()).first;
			partitions.push_back(slice.partition);
		}
		OpenFileInfo info(slice.base_path);
		if (slice.base_size > 0) {
			info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
			info.extended_info->options["file_size"] = Value::BIGINT(UnsafeNumericCast<int64_t>(slice.base_size));
		}
		files.push_back(std::move(info));
		file_partition.push_back(entry->second);
	}
}

unique_ptr<MultiFileList> HudiMultiFileList::ComplexFilterPushdown(ClientContext &context,
                                                                   const MultiFileOptions &options,
                                                                   MultiFilePushdownInfo &info,
                                                                   vector<unique_ptr<Expression>> &filters) const {
	if (partition_fields.empty() || partitions.empty() || filters.empty()) {
		return nullptr;
	}
	// every partition path must consist of one directory per partition field
	vector<OpenFileInfo> synthetic;
	for (idx_t p = 0; p < partitions.size(); p++) {
		auto segments = StringUtil::Split(partitions[p], '/');
		if (segments.size() != partition_fields.size()) {
			return nullptr;
		}
		string synthetic_path;
		for (idx_t i = 0; i < segments.size(); i++) {
			auto value = segments[i];
			if (hive_style || value.find('=') != string::npos) {
				auto eq = value.find('=');
				if (eq != string::npos && value.substr(0, eq) == partition_fields[i]) {
					value = value.substr(eq + 1);
				}
			}
			if (value == "__HIVE_DEFAULT_PARTITION__") {
				synthetic_path += "/" + partition_fields[i] + "=" + value;
			} else {
				synthetic_path += "/" + partition_fields[i] + "=" + EscapePartitionValue(value);
			}
		}
		synthetic.emplace_back(synthetic_path + "/" + std::to_string(p));
	}
	HivePartitioningFilterInfo filter_info;
	for (idx_t i = 0; i < info.column_ids.size(); i++) {
		if (IsVirtualColumn(info.column_ids[i])) {
			continue;
		}
		filter_info.column_map.insert({info.column_names[info.column_ids[i]], i});
	}
	filter_info.hive_enabled = true;
	filter_info.filename_enabled = false;
	filter_info.filename_column = Identifier("filename");
	auto before = synthetic.size();
	HivePartitioning::ApplyFiltersToFileList(context, synthetic, filters, filter_info, info);
	if (synthetic.size() == before) {
		return nullptr;
	}
	unordered_set<idx_t> kept;
	for (auto &entry : synthetic) {
		auto slash = entry.path.rfind('/');
		kept.insert(UnsafeNumericCast<idx_t>(std::atoll(entry.path.c_str() + slash + 1)));
	}
	auto result = make_uniq<HudiMultiFileList>(*this);
	result->files.clear();
	result->file_partition.clear();
	for (idx_t i = 0; i < files.size(); i++) {
		if (kept.count(file_partition[i])) {
			result->files.push_back(files[i]);
			result->file_partition.push_back(file_partition[i]);
		}
	}
	return std::move(result);
}

vector<OpenFileInfo> HudiMultiFileList::GetAllFiles() const {
	return files;
}

FileExpandResult HudiMultiFileList::GetExpandResult() const {
	if (files.empty()) {
		return FileExpandResult::NO_FILES;
	}
	return files.size() == 1 ? FileExpandResult::SINGLE_FILE : FileExpandResult::MULTIPLE_FILES;
}

idx_t HudiMultiFileList::GetTotalFileCount() const {
	return files.size();
}

unique_ptr<MultiFileList> HudiMultiFileList::Copy() const {
	return make_uniq<HudiMultiFileList>(*this);
}

OpenFileInfo HudiMultiFileList::GetFile(idx_t i) const {
	if (i >= files.size()) {
		return OpenFileInfo();
	}
	return files[i];
}

//===--------------------------------------------------------------------===//
// Reader
//===--------------------------------------------------------------------===//
unique_ptr<MultiFileReader> HudiMultiFileReader::CreateInstance(const BoundTableFunction &table) {
	return make_uniq<HudiMultiFileReader>();
}

shared_ptr<MultiFileList> HudiMultiFileReader::CreateFileList(ClientContext &context, const vector<string> &paths,
                                                              const FileGlobInput &glob_input) {
	if (paths.size() != 1) {
		throw BinderException("hudi scans take a single table path");
	}
	context_ptr = context;
	return make_shared_ptr<HudiMultiFileList>(context, paths[0]);
}

bool HudiMultiFileReader::ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
                                      ClientContext &context) {
	auto name = StringUtil::Lower(key.GetIdentifierName());
	if (name == "query_type") {
		scan_options.query_type = val.ToString();
		return true;
	}
	if (name == "as_of") {
		scan_options.as_of = HudiNormalizeInstant(val.ToString(), true);
		return true;
	}
	if (name == "begin_instant") {
		scan_options.begin_instant = HudiNormalizeInstant(val.ToString(), false);
		return true;
	}
	if (name == "skip_log_slices") {
		scan_options.skip_log_slices = val.GetValue<bool>();
		return true;
	}
	return MultiFileReader::ParseOption(key, val, options, context);
}

bool HudiMultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                               vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	auto &list = files.Cast<HudiMultiFileList>();
	options.auto_detect_hive_partitioning = false;
	options.hive_partitioning = false;
	list.Bind(*context_ptr, scan_options, return_types, names);
	bind_data.schema = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(names, return_types);
	bind_data.mapping = MultiFileColumnMappingMode::BY_NAME;
	return true;
}

void HudiFunctions::RegisterParquetScan(ExtensionLoader &loader) {
	auto &parquet_scan = loader.GetTableFunction("parquet_scan");
	auto copy = parquet_scan.functions;
	copy.ApplyToFunctions([](TableFunction &function) {
		function.get_multi_file_reader = HudiMultiFileReader::CreateInstance;
		function.late_materialization = false;
		function.statistics = nullptr;
		function.table_scan_progress = nullptr;
		function.GetSignature().ExtendTypedKwargs([](TypedKwargs &options) {
			options.Add("query_type", LogicalType::VARCHAR)
			    .Add("as_of", LogicalType::VARCHAR)
			    .Add("begin_instant", LogicalType::VARCHAR)
			    .Add("skip_log_slices", LogicalType::BOOLEAN);
		});
		function.SetName("hudi_parquet_scan");
	});
	copy.SetName("hudi_parquet_scan");
	loader.RegisterFunction(copy);
}

} // namespace duckdb
