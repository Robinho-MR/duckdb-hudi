#include "hudi_log.hpp"

#include "hudi_avro.hpp"
#include "hudi_functions.hpp"
#include "hudi_table.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/query_result.hpp"
#include <filesystem>
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/keyword_helper.hpp"

namespace duckdb {

static const char LOG_MAGIC[] = "#HUDI#";

namespace {

class BigEndianReader {
public:
	BigEndianReader(const string &data, idx_t pos) : data(data), pos(pos) {
	}
	template <class T>
	T Read() {
		if (pos + sizeof(T) > data.size()) {
			throw InvalidInputException("Hudi: truncated log file");
		}
		uint64_t v = 0;
		for (idx_t i = 0; i < sizeof(T); i++) {
			v = (v << 8) | static_cast<uint8_t>(data[pos + i]);
		}
		pos += sizeof(T);
		return static_cast<T>(v);
	}
	string ReadString(idx_t len) {
		if (pos + len > data.size()) {
			throw InvalidInputException("Hudi: truncated log file");
		}
		auto result = data.substr(pos, len);
		pos += len;
		return result;
	}
	idx_t Pos() const {
		return pos;
	}
	void Skip(idx_t n) {
		pos += n;
	}

private:
	const string &data;
	idx_t pos;
};

} // namespace

vector<HudiLogBlock> HudiParseLogBlocks(const string &content, const string &path) {
	vector<HudiLogBlock> blocks;
	idx_t pos = 0;
	while (pos + 6 <= content.size()) {
		if (content.compare(pos, 6, LOG_MAGIC) != 0) {
			// trailing garbage / corrupt block: stop reading
			break;
		}
		BigEndianReader reader(content, pos + 6);
		auto block_size = reader.Read<uint64_t>();
		idx_t block_start = pos + 6;
		if (block_start + block_size > content.size()) {
			// partially written block
			break;
		}
		HudiLogBlock block;
		block.version = reader.Read<uint32_t>();
		auto type = reader.Read<uint32_t>();
		if (type > 6) {
			throw InvalidInputException("Hudi: unknown log block type %d in '%s'", type, path);
		}
		block.type = static_cast<HudiLogBlockType>(type);
		auto header_count = reader.Read<uint32_t>();
		for (uint32_t i = 0; i < header_count; i++) {
			auto key = reader.Read<uint32_t>();
			auto len = reader.Read<uint32_t>();
			auto value = reader.ReadString(len);
			switch (key) {
			case 0:
				block.instant = value;
				break;
			case 1:
				block.target_instant = value;
				break;
			case 2:
				block.schema = value;
				break;
			case 3:
				block.command_type = std::atoi(value.c_str());
				break;
			default:
				break;
			}
		}
		block.content_size = reader.Read<uint64_t>();
		block.content_offset = reader.Pos();
		blocks.push_back(std::move(block));
		pos = block_start + block_size;
	}
	return blocks;
}

//===--------------------------------------------------------------------===//
// hudi_log_records
//===--------------------------------------------------------------------===//
namespace {

struct LogRow {
	vector<Value> values;
	bool deleted = false;
	//! A delete with the default ordering value overrides everything
	bool forced = false;
	Value ordering;
	idx_t seq = 0;
};

struct HudiLogBindData : public TableFunctionData {
	idx_t value_columns = 0;
	vector<string> files;
	string schema_json;
	unordered_set<string> valid_instants;
	string ordering_field;
	bool commit_time_ordering = false;
	string as_of;
};

struct HudiLogState : public GlobalTableFunctionState {
	mutex lock;
	idx_t offset = 0;
	vector<column_t> column_ids;
	vector<LogRow> rows;
};

Value DecodeOrderingWrapper(AvroDecoder &dec, bool &forced) {
	auto branch = dec.ReadLong();
	forced = false;
	switch (branch) {
	case 0:
		forced = true;
		return Value();
	case 1:
		return Value::BOOLEAN(dec.ReadByte() != 0);
	case 2: {
		auto v = dec.ReadLong();
		forced = v == 0;
		return Value::INTEGER(UnsafeNumericCast<int32_t>(v));
	}
	case 3: {
		auto v = dec.ReadLong();
		forced = v == 0;
		return Value::BIGINT(v);
	}
	case 4: {
		AvroSchema float_schema;
		float_schema.kind = AvroKind::FLOAT;
		return Value::FLOAT(static_cast<float>(dec.Read(float_schema).d));
	}
	case 5: {
		AvroSchema double_schema;
		double_schema.kind = AvroKind::DOUBLE;
		return Value::DOUBLE(dec.Read(double_schema).d);
	}
	case 6:
	case 9:
		dec.ReadBytes();
		return Value();
	case 7:
		return Value(dec.ReadString());
	case 8:
		return Value::DATE(date_t(UnsafeNumericCast<int32_t>(dec.ReadLong())));
	case 10:
		return Value::TIME(dtime_t(dec.ReadLong()));
	case 11:
	case 12:
		return Value::TIMESTAMP(timestamp_t(dec.ReadLong()));
	default:
		throw InvalidInputException("Hudi: unsupported delete record ordering type");
	}
}

class LogMerger {
public:
	LogMerger(ClientContext &context_p, const AvroSchema &schema, string ordering_field_p, bool commit_time_ordering_p,
	          const unordered_set<string> &valid_instants_p, const string &as_of_p)
	    : context(context_p), schema(schema), ordering_field(std::move(ordering_field_p)), commit_time_ordering(commit_time_ordering_p),
	      valid_instants(valid_instants_p), as_of(as_of_p) {
		for (idx_t i = 0; i < schema.fields.size(); i++) {
			types.push_back(schema.fields[i].schema->ToLogicalType());
			if (schema.fields[i].name == ordering_field) {
				ordering_idx = i;
			}
			if (schema.fields[i].name == "_hoodie_record_key") {
				key_idx = i;
			}
			if (schema.fields[i].name == "_hoodie_partition_path") {
				partition_idx = i;
			}
		}
		if (key_idx == DConstants::INVALID_INDEX) {
			throw InvalidInputException("Hudi: table schema has no _hoodie_record_key meta field");
		}
	}

	void ProcessFile(const string &content, const string &path) {
		auto blocks = HudiParseLogBlocks(content, path);
		// rollback commands invalidate earlier blocks of the target instant
		unordered_set<string> rolled_back;
		for (auto &block : blocks) {
			if (block.type == HudiLogBlockType::COMMAND && block.command_type == 0) {
				rolled_back.insert(block.target_instant);
			}
		}
		for (auto &block : blocks) {
			if (block.type == HudiLogBlockType::COMMAND || block.type == HudiLogBlockType::CORRUPT) {
				continue;
			}
			if (!valid_instants.count(block.instant) || rolled_back.count(block.instant)) {
				continue;
			}
			if (!as_of.empty() && block.instant > as_of) {
				continue;
			}
			auto data = const_data_ptr_cast(content.data()) + block.content_offset;
			if (block.type == HudiLogBlockType::DELETE_BLOCK) {
				ProcessDeleteBlock(data, block.content_size, path);
			} else if (block.type == HudiLogBlockType::AVRO_DATA) {
				ProcessAvroBlock(block, data, path);
			} else if (block.type == HudiLogBlockType::PARQUET_DATA) {
				ProcessParquetBlock(block, data, path);
			} else {
				throw NotImplementedException("Hudi: log block type %d is not supported (%s)",
				                              static_cast<int>(block.type), path);
			}
		}
	}

	vector<LogRow> Finish() {
		vector<LogRow> result;
		result.reserve(rows.size());
		for (auto &entry : rows) {
			result.push_back(std::move(entry.second));
		}
		return result;
	}

	const vector<LogicalType> &Types() const {
		return types;
	}

private:
	void ProcessDeleteBlock(const_data_ptr_t data, idx_t size, const string &path) {
		AvroDecoder outer(data, size);
		// int version, int length
		auto read_int = [&]() {
			uint32_t v = 0;
			for (int i = 0; i < 4; i++) {
				v = (v << 8) | outer.ReadByte();
			}
			return v;
		};
		auto version = read_int();
		if (version < 3) {
			throw NotImplementedException("Hudi: delete block version %d is not supported (%s)", version, path);
		}
		auto len = read_int();
		AvroDecoder dec(outer.Position(), len);
		while (true) {
			auto count = dec.ReadLong();
			if (count == 0) {
				break;
			}
			if (count < 0) {
				count = -count;
				dec.ReadLong();
			}
			for (int64_t k = 0; k < count; k++) {
				string key, partition;
				bool has_partition = false;
				if (dec.ReadLong() == 1) {
					key = dec.ReadString();
				}
				if (dec.ReadLong() == 1) {
					partition = dec.ReadString();
					has_partition = true;
				}
				bool forced;
				auto ordering = DecodeOrderingWrapper(dec, forced);
				LogRow row;
				row.values.assign(types.size(), Value());
				for (idx_t i = 0; i < types.size(); i++) {
					row.values[i] = Value(types[i]);
				}
				row.values[key_idx] = Value(key);
				if (partition_idx != DConstants::INVALID_INDEX && has_partition) {
					row.values[partition_idx] = Value(partition);
				}
				row.deleted = true;
				row.forced = forced;
				if (ordering_idx != DConstants::INVALID_INDEX && !ordering.IsNull()) {
					auto casted = ordering.DefaultTryCastAs(types[ordering_idx]);
					if (casted) {
						row.ordering = *casted;
						row.values[ordering_idx] = *casted;
					}
				}
				Merge(key + string(1, '\x01') + (has_partition ? partition : string()), std::move(row));
			}
		}
	}

	void ProcessParquetBlock(const HudiLogBlock &block, const_data_ptr_t data, const string &path) {
		auto &fs = FileSystem::GetFileSystem(context);
		auto temp_path = fs.JoinPath(std::filesystem::temp_directory_path().string(),
		                             "hudi_log_block_" + UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
		{
			auto handle = fs.OpenFile(temp_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			handle->Write(context, const_cast<data_ptr_t>(data), block.content_size);
			handle->Sync();
		}
		unique_ptr<QueryResult> result;
		try {
			Connection con(*context.db);
			result = con.Query("SELECT * FROM read_parquet(" + KeywordHelper::WriteQuoted(temp_path, '\'') + ")");
		} catch (...) {
			fs.TryRemoveFile(temp_path);
			throw;
		}
		fs.TryRemoveFile(temp_path);
		if (result->HasError()) {
			result->ThrowError("Hudi: cannot read parquet log block of '" + path + "': ");
		}
		vector<idx_t> mapping(result->GetNames().size(), DConstants::INVALID_INDEX);
		for (idx_t i = 0; i < result->GetNames().size(); i++) {
			for (idx_t j = 0; j < schema.fields.size(); j++) {
				if (schema.fields[j].name == result->GetNames()[i].GetIdentifierName()) {
					mapping[i] = j;
					break;
				}
			}
		}
		while (auto chunk = result->Fetch()) {
			for (idx_t r = 0; r < chunk->size(); r++) {
				vector<Value> source;
				for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
					source.push_back(chunk->GetValue(c, r));
				}
				AddRecord(source, mapping, path);
			}
		}
	}

	void AddRecord(const vector<Value> &source, const vector<idx_t> &mapping, const string &path) {
		LogRow row;
		row.values.resize(types.size());
		for (idx_t i = 0; i < types.size(); i++) {
			row.values[i] = Value(types[i]);
		}
		for (idx_t i = 0; i < source.size(); i++) {
			if (mapping[i] == DConstants::INVALID_INDEX) {
				continue;
			}
			auto value = source[i];
			if (value.IsNull()) {
				continue;
			}
			if (value.type() != types[mapping[i]]) {
				string error;
				auto casted = value.DefaultTryCastAs(types[mapping[i]], &error);
				if (!casted) {
					throw InvalidInputException("Hudi: cannot convert log column '%s' to %s: %s",
					                            schema.fields[mapping[i]].name, types[mapping[i]].ToString(), error);
				}
				value = *casted;
			}
			row.values[mapping[i]] = std::move(value);
		}
		if (ordering_idx != DConstants::INVALID_INDEX) {
			row.ordering = row.values[ordering_idx];
		}
		auto &key = row.values[key_idx];
		string partition;
		if (partition_idx != DConstants::INVALID_INDEX && !row.values[partition_idx].IsNull()) {
			partition = row.values[partition_idx].ToString();
		}
		if (key.IsNull()) {
			throw InvalidInputException("Hudi: log record without record key in '%s'", path);
		}
		Merge(key.ToString() + string(1, '\x01') + partition, std::move(row));
	}

	void ProcessAvroBlock(const HudiLogBlock &block, const_data_ptr_t data, const string &path) {
		if (block.schema.empty()) {
			throw InvalidInputException("Hudi: data block without schema in '%s'", path);
		}
		auto writer_schema = AvroSchema::Parse(block.schema);
		// map writer fields onto the reader (table) schema
		vector<idx_t> mapping(writer_schema->fields.size(), DConstants::INVALID_INDEX);
		for (idx_t i = 0; i < writer_schema->fields.size(); i++) {
			for (idx_t j = 0; j < schema.fields.size(); j++) {
				if (schema.fields[j].name == writer_schema->fields[i].name) {
					mapping[i] = j;
					break;
				}
			}
		}
		AvroDecoder dec(data, block.content_size);
		auto read_int = [&]() {
			uint32_t v = 0;
			for (int i = 0; i < 4; i++) {
				v = (v << 8) | dec.ReadByte();
			}
			return v;
		};
		auto version = read_int();
		(void)version;
		auto count = read_int();
		for (uint32_t r = 0; r < count; r++) {
			auto len = read_int();
			AvroDecoder rec_dec(dec.Position(), len);
			dec.Skip(len);
			auto record = rec_dec.Read(*writer_schema);
			vector<Value> source;
			source.reserve(record.children.size());
			for (auto &child : record.children) {
				source.push_back(child.ToValue());
			}
			AddRecord(source, mapping, path);
		}
	}

	void Merge(const string &key, LogRow &&row) {
		row.seq = ++counter;
		auto entry = rows.find(key);
		if (entry == rows.end()) {
			rows.emplace(key, std::move(row));
			return;
		}
		auto &existing = entry->second;
		bool new_wins;
		if (commit_time_ordering || row.forced) {
			new_wins = true;
		} else if (existing.forced) {
			new_wins = true;
		} else if (row.ordering.IsNull()) {
			new_wins = existing.ordering.IsNull();
		} else if (existing.ordering.IsNull()) {
			new_wins = true;
		} else {
			new_wins = row.ordering >= existing.ordering;
		}
		if (new_wins) {
			existing = std::move(row);
		}
	}

private:
	ClientContext &context;
	const AvroSchema &schema;
	string ordering_field;
	bool commit_time_ordering;
	const unordered_set<string> &valid_instants;
	string as_of;
	vector<LogicalType> types;
	idx_t ordering_idx = DConstants::INVALID_INDEX;
	idx_t key_idx = DConstants::INVALID_INDEX;
	idx_t partition_idx = DConstants::INVALID_INDEX;
	unordered_map<string, LogRow> rows;
	idx_t counter = 0;
};

unique_ptr<FunctionData> HudiLogBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	// (files, avro schema, valid instants, ordering field, commit time ordering)
	auto result = make_uniq<HudiLogBindData>();
	vector<string> files;
	for (auto &f : ListValue::GetChildren(input.inputs[0])) {
		files.push_back(f.ToString());
	}
	auto schema = AvroSchema::Parse(input.inputs[1].ToString());
	result->files = std::move(files);
	result->schema_json = input.inputs[1].ToString();
	for (auto &i : ListValue::GetChildren(input.inputs[2])) {
		result->valid_instants.insert(i.ToString());
	}
	result->ordering_field = input.inputs[3].IsNull() ? string() : input.inputs[3].ToString();
	result->commit_time_ordering = input.inputs[4].GetValue<bool>();
	auto as_of_param = input.named_parameters.find("as_of");
	if (as_of_param != input.named_parameters.end() && !as_of_param->second.IsNull()) {
		result->as_of = as_of_param->second.ToString();
	}
	result->value_columns = schema->fields.size();
	for (idx_t i = 0; i < schema->fields.size(); i++) {
		names.emplace_back(schema->fields[i].name);
		return_types.push_back(schema->fields[i].schema->ToLogicalType());
	}
	names.emplace_back("_hudi_deleted");
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("_hudi_forced");
	return_types.push_back(LogicalType::BOOLEAN);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> HudiLogInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<HudiLogBindData>();
	auto result = make_uniq<HudiLogState>();
	result->column_ids = input.column_ids;
	auto schema = AvroSchema::Parse(bind.schema_json);
	LogMerger merger(context, *schema, bind.ordering_field, bind.commit_time_ordering, bind.valid_instants,
	                 bind.as_of);
	for (auto &file : bind.files) {
		auto content = HudiTable::ReadFile(context, file);
		merger.ProcessFile(content, file);
	}
	result->rows = merger.Finish();
	return std::move(result);
}

void HudiLogFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind = data.bind_data->Cast<HudiLogBindData>();
	auto &state = data.global_state->Cast<HudiLogState>();
	lock_guard<mutex> guard(state.lock);
	idx_t count = 0;
	auto &column_ids = state.column_ids;
	auto value_columns = bind.value_columns;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &row = state.rows[state.offset++];
		for (idx_t c = 0; c < column_ids.size(); c++) {
			auto col = column_ids[c];
			if (col < value_columns) {
				output.SetValue(c, count, row.values[col]);
			} else if (col == value_columns) {
				output.SetValue(c, count, Value::BOOLEAN(row.deleted));
			} else if (col == value_columns + 1) {
				output.SetValue(c, count, Value::BOOLEAN(row.forced));
			}
		}
		count++;
	}
	output.SetCardinality(count);
}

} // namespace

void HudiFunctions::RegisterLogFunctions(ExtensionLoader &loader) {
	TableFunction fun("hudi_log_records",
	                  {LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR,
	                   LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR, LogicalType::BOOLEAN},
	                  HudiLogFunction, HudiLogBind, HudiLogInit);
	fun.projection_pushdown = true;
	fun.GetSignature().WithTypedKwargs("options",
	                                   [](TypedKwargs &options) { options.Add("as_of", LogicalType::VARCHAR); });
	loader.RegisterFunction(fun);
}

} // namespace duckdb
