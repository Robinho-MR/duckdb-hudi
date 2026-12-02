#include "hudi_functions.hpp"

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
	bool merge_on_read = table.Config().IsMergeOnRead() && query_type == "snapshot";
	string files;
	for (auto &slice : slices) {
		if (slice.base_path.empty()) {
			continue;
		}
		if (merge_on_read && !slice.logs.empty()) {
			throw NotImplementedException("hudi_scan: merging log files is not implemented yet");
		}
		if (!files.empty()) {
			files += ", ";
		}
		files += QuoteString(slice.base_path);
	}
	if (files.empty()) {
		throw InvalidInputException("hudi_scan: table '%s' has no readable data files", path);
	}
	return ParseSelect(context, "SELECT * FROM read_parquet([" + files + "], union_by_name=true)");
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
}

} // namespace duckdb
