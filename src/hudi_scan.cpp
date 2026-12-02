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
static string BuildMergeQuery(ClientContext &context, HudiTable &table, const string &as_of, const string &base_files,
                              const string &log_files) {
	auto &config = table.Config();
	auto schema_json = table.LatestSchema(context, as_of);
	if (schema_json.empty()) {
		throw InvalidInputException("hudi_scan: cannot determine the table schema from the commit metadata");
	}
	auto schema = AvroSchema::Parse(schema_json);
	if (!schema->fields.empty() && schema->fields[0].name != "_hoodie_commit_time") {
		// the commit metadata records the schema without the meta fields
		static const char *META_FIELDS = "{\"name\":\"_hoodie_commit_time\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_commit_seqno\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_record_key\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_partition_path\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_file_name\",\"type\":[\"null\",\"string\"]},";
		auto pos = schema_json.find("\"fields\"");
		pos = pos == string::npos ? pos : schema_json.find('[', pos);
		if (pos == string::npos) {
			throw InvalidInputException("hudi_scan: unexpected table schema");
		}
		schema_json.insert(pos + 1, META_FIELDS);
		schema = AvroSchema::Parse(schema_json);
	}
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
	string base_query;
	if (!base_files.empty()) {
		base_query = "SELECT * FROM read_parquet([" + base_files + "], union_by_name=true)";
	} else {
		string cols;
		for (auto &f : schema->fields) {
			cols += (cols.empty() ? "" : ", ") + string("NULL::") + f.schema->ToLogicalType().ToString() + " AS " +
			        QuoteIdent(f.name);
		}
		base_query = "SELECT " + cols + " WHERE false";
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

static unique_ptr<TableRef> HudiScanBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	if (input.inputs[0].IsNull()) {
		throw BinderException("hudi_scan: path cannot be NULL");
	}
	auto path = input.inputs[0].ToString();
	string query_type = "snapshot";
	string as_of;
	for (auto &entry : input.named_parameters) {
		auto name = StringUtil::Lower(entry.first.GetIdentifierName());
		if (entry.second.IsNull()) {
			throw BinderException("hudi_scan: option '%s' cannot be NULL", name);
		}
		if (name == "query_type") {
			query_type = StringUtil::Lower(entry.second.ToString());
		} else if (name == "as_of") {
			as_of = HudiNormalizeInstant(entry.second.ToString(), true);
		}
	}
	if (query_type != "snapshot" && query_type != "read_optimized") {
		throw BinderException("hudi_scan: unknown query_type '%s' (expected snapshot or read_optimized)", query_type);
	}
	HudiTable table(context, path);
	auto slices = table.GetFileSlices(context, as_of);
	auto &config = table.Config();
	bool merge_on_read = config.IsMergeOnRead() && query_type == "snapshot";
	string plain_files;
	string merge_base_files;
	string merge_log_files;
	for (auto &slice : slices) {
		if (merge_on_read && !slice.logs.empty()) {
			if (!slice.base_path.empty()) {
				merge_base_files += (merge_base_files.empty() ? "" : ", ") + QuoteString(slice.base_path);
			}
			for (auto &log : slice.logs) {
				merge_log_files += (merge_log_files.empty() ? "" : ", ") + QuoteString(log.path);
			}
			continue;
		}
		if (slice.base_path.empty()) {
			continue;
		}
		plain_files += (plain_files.empty() ? "" : ", ") + QuoteString(slice.base_path);
	}
	if (plain_files.empty() && merge_log_files.empty()) {
		throw InvalidInputException("hudi_scan: table '%s' has no readable data files", path);
	}
	string plain_query = "SELECT * FROM read_parquet([" + plain_files + "], union_by_name=true)";
	if (merge_log_files.empty()) {
		return ParseSelect(context, plain_query);
	}
	auto query = BuildMergeQuery(context, table, as_of, merge_base_files, merge_log_files);
	if (!plain_files.empty()) {
		query = "SELECT * FROM (" + query + ") UNION ALL BY NAME " + plain_query;
	}
	return ParseSelect(context, query);
}

TableFunction HudiFunctions::GetScanFunction() {
	TableFunction fun("hudi_scan", {LogicalType::VARCHAR}, nullptr, nullptr);
	fun.bind_replace = HudiScanBindReplace;
	fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("query_type", LogicalType::VARCHAR).Add("as_of", LogicalType::ANY);
	});
	return fun;
}

void HudiFunctions::Register(ExtensionLoader &loader) {
	loader.RegisterFunction(GetScanFunction());
	RegisterMetadataFunctions(loader);
	RegisterLogFunctions(loader);
}

} // namespace duckdb
