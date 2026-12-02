#include "hudi_functions.hpp"

#include "hudi_avro.hpp"
#include "hudi_table.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

string HudiNormalizeInstant(const string &input, bool end_of_range) {
	string digits;
	for (auto c : input) {
		if (StringUtil::CharacterIsDigit(c)) {
			digits += c;
		}
	}
	if (digits.empty()) {
		throw InvalidInputException("Hudi: invalid instant '%s'", input);
	}
	// yyyyMMddHHmmssSSS
	if (digits.size() > 17) {
		digits = digits.substr(0, 17);
	}
	if (digits.size() == 14 && end_of_range) {
		// seconds precision: include the whole second
		return digits + "999";
	}
	auto pad = end_of_range ? '9' : '0';
	if (digits.size() < 17 && digits.size() >= 8 && end_of_range) {
		// a coarser timestamp ends at the last ms of the interval
		digits.append(17 - digits.size(), '9');
		return digits;
	}
	digits.append(17 - digits.size(), pad);
	return digits;
}

static string QuoteString(const string &s) {
	return KeywordHelper::WriteQuoted(s, '\'');
}

static unique_ptr<TableRef> ParseSelect(ClientContext &context, const string &query) {
	if (std::getenv("HUDI_DEBUG_SQL")) {
		fprintf(stderr, "%s\n", query.c_str());
	}
	Parser parser(context);
	parser.ParseQuery(query);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw InternalException("Hudi: expected a single SELECT statement");
	}
	auto select = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
	return make_uniq<SubqueryRef>(std::move(select));
}

static string QuoteIdent(const string &s) {
	return KeywordHelper::WriteQuoted(s, '"');
}

//! Builds the SQL merging base files with their log records (file slices of a merge-on-read table)
static string BuildMergeQuery(HudiTable &table, const string &as_of, const string &schema_json,
                              const string &base_files, const string &log_files) {
	auto &config = table.Config();
	auto schema = AvroSchema::Parse(schema_json);
	string ordering_field = config.Get("hoodie.table.precombine.field", config.Get("hoodie.table.ordering.fields"));
	auto comma = ordering_field.find(',');
	if (comma != string::npos) {
		ordering_field = ordering_field.substr(0, comma);
	}
	auto merge_mode = config.Get("hoodie.record.merge.mode");
	bool commit_time = StringUtil::CIEquals(merge_mode, "COMMIT_TIME_ORDERING") || ordering_field.empty();
	if (merge_mode.empty() && StringUtil::Contains(config.Get("hoodie.compaction.payload.class"), "OverwriteWithLatest")) {
		commit_time = true;
	}
	string valid_list;
	for (auto &instant : table.CompletedDataInstants(as_of)) {
		valid_list += (valid_list.empty() ? "" : ", ") + QuoteString(instant.time);
	}
	// columns added after the base file was written are filled with NULLs
	string schema_cols;
	for (auto &f : schema->fields) {
		schema_cols += (schema_cols.empty() ? "" : ", ") + string("NULL::") + f.schema->ToLogicalType().ToString() +
		               " AS " + QuoteIdent(f.name);
	}
	string schema_query = "SELECT " + schema_cols + " WHERE false";
	string base_query = schema_query;
	if (!base_files.empty()) {
		base_query = "SELECT * FROM read_parquet([" + base_files + "], union_by_name=true) UNION ALL BY NAME " +
		             schema_query;
	}
	string log_query = "SELECT * FROM hudi_log_records([" + log_files + "], " + QuoteString(schema_json) + ", [" +
	                   valid_list + "]::VARCHAR[], " +
	                   (ordering_field.empty() ? string("NULL") : QuoteString(ordering_field)) + ", " +
	                   (commit_time ? "true" : "false") + (as_of.empty() ? "" : ", as_of := " + QuoteString(as_of)) + ")";
	string inner_cols;
	string outer_cols;
	for (auto &f : schema->fields) {
		inner_cols += "b." + QuoteIdent(f.name) + " AS " + QuoteIdent("b__" + f.name) + ", l." + QuoteIdent(f.name) +
		              " AS " + QuoteIdent("l__" + f.name) + ", ";
		outer_cols += (outer_cols.empty() ? "" : ", ") + string("CASE WHEN use_log THEN ") +
		              QuoteIdent("l__" + f.name) + " ELSE " + QuoteIdent("b__" + f.name) + " END AS " +
		              QuoteIdent(f.name);
	}
	string use_log;
	if (commit_time) {
		use_log = "l._hoodie_record_key IS NOT NULL";
	} else {
		use_log = "l._hoodie_record_key IS NOT NULL AND (b._hoodie_record_key IS NULL OR l._hudi_forced OR "
		          "b." + QuoteIdent(ordering_field) + " IS NULL OR (l." + QuoteIdent(ordering_field) +
		          " IS NOT NULL AND l." + QuoteIdent(ordering_field) + " >= b." + QuoteIdent(ordering_field) + "))";
	}
	return "SELECT " + outer_cols + " FROM (SELECT " + inner_cols + "(" + use_log +
	       ") AS use_log, l._hudi_deleted AS l_deleted FROM (" + base_query + ") b FULL OUTER JOIN (" + log_query +
	       ") l ON b._hoodie_record_key = l._hoodie_record_key AND b._hoodie_partition_path IS NOT DISTINCT FROM "
	       "l._hoodie_partition_path) WHERE NOT coalesce(use_log AND l_deleted, false)";
}

//! Partition columns that were not written to the data files are derived from the partition path
static string AddPartitionColumns(ClientContext &context, HudiTable &table, const string &as_of, const string &query) {
	auto &config = table.Config();
	auto fields = config.PartitionFields();
	if (fields.empty()) {
		return query;
	}
	AvroSchemaPtr schema;
	auto schema_json = table.LatestSchema(context, as_of);
	if (!schema_json.empty()) {
		schema = AvroSchema::Parse(schema_json);
	}
	bool hive_style = StringUtil::CIEquals(config.Get("hoodie.datasource.write.hive_style_partitioning", "false"), "true");
	string cols;
	string added;
	for (idx_t i = 0; i < fields.size(); i++) {
		LogicalType type = LogicalType::VARCHAR;
		bool in_schema = false;
		if (schema) {
			for (auto &f : schema->fields) {
				if (f.name == fields[i]) {
					type = f.schema->ToLogicalType();
					in_schema = true;
				}
			}
		}
		string part = "string_split(_hoodie_partition_path, '/')[" + std::to_string(i + 1) + "]";
		if (hive_style || fields.size() > 1) {
			// strip an optional "field=" prefix
			part = "regexp_replace(" + part + ", '^[^=]*=', '')";
		}
		part = "CASE WHEN " + part + " = '__HIVE_DEFAULT_PARTITION__' THEN NULL ELSE " + part + " END";
		auto expression = string("TRY_CAST(") + part + " AS " + type.ToString() + ") AS " + QuoteIdent(fields[i]);
		auto &target = in_schema ? cols : added;
		target += (target.empty() ? "" : ", ") + expression;
	}
	return "SELECT *" + (cols.empty() ? string() : " REPLACE (" + cols + ")") + (added.empty() ? string() : ", " + added) +
	       " FROM (" + query + ")";
}

static unique_ptr<TableRef> HudiScanBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	if (input.inputs[0].IsNull()) {
		throw BinderException("hudi_scan: path cannot be NULL");
	}
	auto path = input.inputs[0].ToString();
	string query_type = "snapshot";
	string as_of;
	string begin_instant;
	for (auto &entry : input.named_parameters) {
		auto name = StringUtil::Lower(entry.first.GetIdentifierName());
		if (entry.second.IsNull()) {
			throw BinderException("hudi_scan: option '%s' cannot be NULL", name);
		}
		if (name == "query_type") {
			query_type = StringUtil::Lower(entry.second.ToString());
		} else if (name == "as_of" || name == "end_instant") {
			as_of = HudiNormalizeInstant(entry.second.ToString(), true);
		} else if (name == "begin_instant") {
			begin_instant = HudiNormalizeInstant(entry.second.ToString(), false);
		}
	}
	if (query_type != "snapshot" && query_type != "read_optimized" && query_type != "incremental") {
		throw BinderException(
		    "hudi_scan: unknown query_type '%s' (expected snapshot, read_optimized or incremental)", query_type);
	}
	if (query_type == "incremental") {
		if (begin_instant.empty()) {
			throw BinderException("hudi_scan: incremental queries require begin_instant");
		}
	} else if (!begin_instant.empty()) {
		throw BinderException("hudi_scan: begin_instant requires query_type := 'incremental'");
	}
	HudiTable table(context, path);
	auto &config = table.Config();
	bool merge_on_read = config.IsMergeOnRead() && query_type != "read_optimized";

	auto scan_options = ", query_type := " + QuoteString(query_type == "incremental" ? "snapshot" : query_type) +
	                    (as_of.empty() ? "" : ", as_of := " + QuoteString(as_of)) +
	                    (begin_instant.empty() ? "" : ", begin_instant := " + QuoteString(begin_instant));
	struct MergeGroup {
		string partition;
		string base_files;
		string log_files;
	};
	vector<MergeGroup> groups;
	if (merge_on_read) {
		unordered_map<string, idx_t> group_index;
		for (auto &slice : table.GetFileSlices(context, as_of)) {
			if (slice.logs.empty()) {
				continue;
			}
			auto entry = group_index.find(slice.partition);
			if (entry == group_index.end()) {
				entry = group_index.emplace(slice.partition, groups.size()).first;
				groups.emplace_back();
				groups.back().partition = slice.partition;
			}
			auto &group = groups[entry->second];
			if (!slice.base_path.empty()) {
				group.base_files += (group.base_files.empty() ? "" : ", ") + QuoteString(slice.base_path);
			}
			for (auto &log : slice.logs) {
				if (!begin_instant.empty() && log.instant <= begin_instant && slice.base_instant <= begin_instant) {
					continue;
				}
				group.log_files += (group.log_files.empty() ? "" : ", ") + QuoteString(log.path);
			}
		}
	}
	string query = "SELECT * FROM hudi_parquet_scan(" + QuoteString(path) + scan_options +
	               (merge_on_read ? ", skip_log_slices := true" : "") + ")";
	if (!groups.empty()) {
		if (StringUtil::CIEquals(config.Get("hoodie.populate.meta.fields", "true"), "false")) {
			throw NotImplementedException("hudi_scan: merging log files of tables without meta fields "
			                              "(hoodie.populate.meta.fields=false) is not supported");
		}
		auto schema_json = table.LatestFullSchema(context, as_of);
		if (schema_json.empty()) {
			throw InvalidInputException("hudi_scan: cannot determine the table schema from the commit metadata");
		}
		auto schema = AvroSchema::Parse(schema_json);
		// one branch per partition, with the partition values as constants, lets filters on the partition columns
		// remove the branches (and the log reads) of other partitions
		auto fields = config.PartitionFields();
		bool split = !fields.empty() && groups.size() <= 512 && table.PartitionPathsMatchColumns();
		for (auto &group : groups) {
			if (StringUtil::Split(group.partition, '/').size() != fields.size()) {
				split = false;
			}
		}
		string merged;
		if (!split) {
			string all_base, all_logs;
			for (auto &group : groups) {
				if (!group.base_files.empty()) {
					all_base += (all_base.empty() ? "" : ", ") + group.base_files;
				}
				all_logs += (all_logs.empty() ? "" : ", ") + group.log_files;
			}
			merged = BuildMergeQuery(table, as_of, schema_json, all_base, all_logs);
		} else {
			for (auto &group : groups) {
				if (group.log_files.empty()) {
					continue;
				}
				auto branch = BuildMergeQuery(table, as_of, schema_json, group.base_files, group.log_files);
				auto segments = StringUtil::Split(group.partition, '/');
				string replace;
				for (idx_t i = 0; i < fields.size(); i++) {
					LogicalType type;
					bool found = false;
					for (auto &f : schema->fields) {
						if (f.name == fields[i]) {
							type = f.schema->ToLogicalType();
							found = true;
						}
					}
					if (!found || (type.id() != LogicalTypeId::VARCHAR && !type.IsIntegral())) {
						continue;
					}
					auto value = segments[i];
					auto eq = value.find('=');
					if (eq != string::npos && value.substr(0, eq) == fields[i]) {
						value = value.substr(eq + 1);
					}
					string literal = value == "__HIVE_DEFAULT_PARTITION__"
					                     ? string("NULL::") + type.ToString()
					                     : "CAST(" + QuoteString(value) + " AS " + type.ToString() + ")";
					replace += (replace.empty() ? "" : ", ") + literal + " AS " + QuoteIdent(fields[i]);
				}
				if (!replace.empty()) {
					branch = "SELECT * REPLACE (" + replace + ") FROM (" + branch + ")";
				}
				merged += (merged.empty() ? "" : " UNION ALL ") + string("(") + branch + ")";
			}
		}
		query = "SELECT * FROM (" + merged + ") UNION ALL BY NAME " + query;
	}
	if (StringUtil::CIEquals(config.Get("hoodie.datasource.write.drop.partition.columns", "false"), "true")) {
		query = AddPartitionColumns(context, table, as_of, query);
	}
	if (query_type == "incremental") {
		query = "SELECT * FROM (" + query + ") WHERE _hoodie_commit_time > " + QuoteString(begin_instant);
		if (!as_of.empty()) {
			query += " AND _hoodie_commit_time <= " + QuoteString(as_of);
		}
	}
	return ParseSelect(context, query);
}

TableFunction HudiFunctions::GetScanFunction() {
	TableFunction fun("hudi_scan", {LogicalType::VARCHAR}, nullptr, nullptr);
	fun.bind_replace = HudiScanBindReplace;
	fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("query_type", LogicalType::VARCHAR)
		    .Add("as_of", LogicalType::ANY)
		    .Add("begin_instant", LogicalType::ANY)
		    .Add("end_instant", LogicalType::ANY);
	});
	return fun;
}

void HudiFunctions::Register(ExtensionLoader &loader) {
	loader.RegisterFunction(GetScanFunction());
	RegisterMetadataFunctions(loader);
	RegisterLogFunctions(loader);
	RegisterParquetScan(loader);
	RegisterStorage(loader);
}

} // namespace duckdb
