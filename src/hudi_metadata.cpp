#include "hudi_functions.hpp"

#include "hudi_table.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

struct HudiRowsBindData : public TableFunctionData {
	vector<vector<Value>> rows;
};

struct HudiRowsState : public GlobalTableFunctionState {
	mutex lock;
	idx_t offset = 0;
};

unique_ptr<GlobalTableFunctionState> HudiRowsInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<HudiRowsState>();
}

void HudiRowsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind = data.bind_data->Cast<HudiRowsBindData>();
	auto &state = data.global_state->Cast<HudiRowsState>();
	lock_guard<mutex> guard(state.lock);
	idx_t count = 0;
	while (state.offset < bind.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &row = bind.rows[state.offset++];
		for (idx_t c = 0; c < row.size(); c++) {
			output.SetValue(c, count, row[c]);
		}
		count++;
	}
	output.SetCardinality(count);
}

string TableAction(const HudiInstant &i) {
	return i.action;
}

unique_ptr<FunctionData> TimelineBind(ClientContext &context, TableFunctionBindInput &input,
                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<HudiRowsBindData>();
	names = {Identifier("instant_time"), Identifier("completion_time"), Identifier("action"), Identifier("state")};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	HudiTable table(context, input.inputs[0].ToString());
	for (auto &instant : table.Timeline()) {
		const char *state = instant.state == HudiInstantState::COMPLETED
		                        ? "COMPLETED"
		                        : (instant.state == HudiInstantState::INFLIGHT ? "INFLIGHT" : "REQUESTED");
		result->rows.push_back({Value(instant.time),
		                        instant.completion_time.empty() ? Value() : Value(instant.completion_time),
		                        Value(TableAction(instant)), Value(state)});
	}
	return std::move(result);
}

unique_ptr<FunctionData> FileSlicesBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<HudiRowsBindData>();
	names = {Identifier("partition_path"), Identifier("file_id"), Identifier("base_instant"), Identifier("base_file"),
	         Identifier("log_files")};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                LogicalType::LIST(LogicalType::VARCHAR)};
	string as_of;
	auto entry = input.named_parameters.find("as_of");
	if (entry != input.named_parameters.end() && !entry->second.IsNull()) {
		as_of = HudiNormalizeInstant(entry->second.ToString(), true);
	}
	HudiTable table(context, input.inputs[0].ToString());
	for (auto &slice : table.GetFileSlices(context, as_of)) {
		vector<Value> logs;
		for (auto &log : slice.logs) {
			logs.emplace_back(log.path);
		}
		result->rows.push_back({Value(slice.partition), Value(slice.file_id),
		                        slice.base_instant.empty() ? Value() : Value(slice.base_instant),
		                        slice.base_path.empty() ? Value() : Value(slice.base_path),
		                        Value::LIST(LogicalType::VARCHAR, std::move(logs))});
	}
	return std::move(result);
}

unique_ptr<FunctionData> TableInfoBind(ClientContext &context, TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<HudiRowsBindData>();
	names = {Identifier("key"), Identifier("value")};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
	HudiTable table(context, input.inputs[0].ToString());
	for (auto &prop : table.Config().Properties()) {
		result->rows.push_back({Value(prop.first), Value(prop.second)});
	}
	return std::move(result);
}

} // namespace

void HudiFunctions::RegisterMetadataFunctions(ExtensionLoader &loader) {
	TableFunction timeline("hudi_timeline", {LogicalType::VARCHAR}, HudiRowsFunction, TimelineBind, HudiRowsInit);
	loader.RegisterFunction(timeline);

	TableFunction slices("hudi_file_slices", {LogicalType::VARCHAR}, HudiRowsFunction, FileSlicesBind, HudiRowsInit);
	slices.GetSignature().WithTypedKwargs("options",
	                                      [](TypedKwargs &options) { options.Add("as_of", LogicalType::ANY); });
	loader.RegisterFunction(slices);

	TableFunction info("hudi_table_info", {LogicalType::VARCHAR}, HudiRowsFunction, TableInfoBind, HudiRowsInit);
	loader.RegisterFunction(info);
}

} // namespace duckdb
