#include "hudi_avro.hpp"

#include "duckdb/common/json_document.hpp"
#include "miniz.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Schema
//===--------------------------------------------------------------------===//
using AvroNamedTypes = unordered_map<string, AvroSchemaPtr>;

static AvroSchemaPtr ParseSchemaValue(const JSONValue &val, AvroNamedTypes &named, const string &ns);

static AvroKind PrimitiveKind(const string &name, bool &ok) {
	ok = true;
	if (name == "null") {
		return AvroKind::NUL;
	} else if (name == "boolean") {
		return AvroKind::BOOLEAN;
	} else if (name == "int") {
		return AvroKind::INT;
	} else if (name == "long") {
		return AvroKind::LONG;
	} else if (name == "float") {
		return AvroKind::FLOAT;
	} else if (name == "double") {
		return AvroKind::DOUBLE;
	} else if (name == "bytes") {
		return AvroKind::BYTES;
	} else if (name == "string") {
		return AvroKind::STRING;
	}
	ok = false;
	return AvroKind::NUL;
}

static AvroSchemaPtr ParseSchemaValue(const JSONValue &val, AvroNamedTypes &named, const string &ns) {
	auto result = make_shared_ptr<AvroSchema>();
	if (val.IsString()) {
		auto name = val.GetString();
		bool ok;
		auto kind = PrimitiveKind(name, ok);
		if (ok) {
			result->kind = kind;
			return result;
		}
		auto entry = named.find(name);
		if (entry == named.end() && !ns.empty()) {
			entry = named.find(ns + "." + name);
		}
		if (entry == named.end()) {
			throw InvalidInputException("Hudi: unknown Avro type '%s'", name);
		}
		return entry->second;
	}
	if (val.IsArray()) {
		result->kind = AvroKind::UNION;
		val.IterateArray([&](JSONValue branch) { result->branches.push_back(ParseSchemaValue(branch, named, ns)); });
		return result;
	}
	if (!val.IsObject()) {
		throw InvalidInputException("Hudi: invalid Avro schema");
	}
	auto type_val = val.GetMember("type");
	if (!type_val.IsValid()) {
		throw InvalidInputException("Hudi: Avro schema without type");
	}
	if (!type_val.IsString()) {
		return ParseSchemaValue(type_val, named, ns);
	}
	auto type = type_val.GetString();
	auto logical = val.GetMember("logicalType");
	if (logical.IsValid() && logical.IsString()) {
		result->logical_type = logical.GetString();
	}
	auto precision = val.GetMember("precision");
	if (precision.IsValid() && precision.IsInteger()) {
		result->precision = UnsafeNumericCast<uint8_t>(precision.GetSignedInteger());
	}
	auto scale = val.GetMember("scale");
	if (scale.IsValid() && scale.IsInteger()) {
		result->scale = UnsafeNumericCast<uint8_t>(scale.GetSignedInteger());
	}
	bool ok;
	auto prim = PrimitiveKind(type, ok);
	if (ok) {
		result->kind = prim;
		return result;
	}
	auto name_val = val.GetMember("name");
	string full_name;
	string new_ns = ns;
	if (name_val.IsValid() && name_val.IsString()) {
		full_name = name_val.GetString();
		auto ns_val = val.GetMember("namespace");
		if (ns_val.IsValid() && ns_val.IsString()) {
			new_ns = ns_val.GetString();
		}
		if (full_name.find('.') == string::npos && !new_ns.empty()) {
			full_name = new_ns + "." + full_name;
		}
		auto dot = full_name.rfind('.');
		if (dot != string::npos) {
			new_ns = full_name.substr(0, dot);
		}
		result->name = name_val.GetString();
	}
	if (type == "record" || type == "error") {
		result->kind = AvroKind::RECORD;
		if (!full_name.empty()) {
			named[full_name] = result;
		}
		auto fields = val.GetMember("fields");
		if (fields.IsValid()) {
			fields.IterateArray([&](JSONValue field) {
				AvroField f;
				f.name = field.GetMember("name").GetString();
				f.schema = ParseSchemaValue(field.GetMember("type"), named, new_ns);
				result->fields.push_back(std::move(f));
			});
		}
	} else if (type == "enum") {
		result->kind = AvroKind::ENUM;
		if (!full_name.empty()) {
			named[full_name] = result;
		}
		val.GetMember("symbols").IterateArray([&](JSONValue s) { result->symbols.push_back(s.GetString()); });
	} else if (type == "array") {
		result->kind = AvroKind::ARRAY;
		result->child = ParseSchemaValue(val.GetMember("items"), named, ns);
	} else if (type == "map") {
		result->kind = AvroKind::MAP;
		result->child = ParseSchemaValue(val.GetMember("values"), named, ns);
	} else if (type == "fixed") {
		result->kind = AvroKind::FIXED;
		result->fixed_size = UnsafeNumericCast<idx_t>(val.GetMember("size").GetSignedInteger());
		if (!full_name.empty()) {
			named[full_name] = result;
		}
	} else {
		auto entry = named.find(type);
		if (entry == named.end()) {
			throw InvalidInputException("Hudi: unknown Avro type '%s'", type);
		}
		return entry->second;
	}
	return result;
}

AvroSchemaPtr AvroSchema::Parse(const string &json) {
	auto doc = JSONDocument::Parse(json.c_str(), json.size());
	AvroNamedTypes named;
	return ParseSchemaValue(doc->GetRoot(), named, string());
}

AvroSchemaPtr AvroSchema::NullableInner() const {
	if (kind != AvroKind::UNION || branches.size() != 2) {
		return nullptr;
	}
	if (branches[0]->kind == AvroKind::NUL) {
		return branches[1];
	}
	if (branches[1]->kind == AvroKind::NUL) {
		return branches[0];
	}
	return nullptr;
}

bool AvroSchema::IsNullable() const {
	if (kind == AvroKind::NUL) {
		return true;
	}
	if (kind != AvroKind::UNION) {
		return false;
	}
	for (auto &b : branches) {
		if (b->kind == AvroKind::NUL) {
			return true;
		}
	}
	return false;
}

LogicalType AvroSchema::ToLogicalType() const {
	switch (kind) {
	case AvroKind::NUL:
		return LogicalType::VARCHAR;
	case AvroKind::BOOLEAN:
		return LogicalType::BOOLEAN;
	case AvroKind::INT:
		if (logical_type == "date") {
			return LogicalType::DATE;
		}
		if (logical_type == "time-millis") {
			return LogicalType::TIME;
		}
		return LogicalType::INTEGER;
	case AvroKind::LONG:
		if (logical_type == "timestamp-micros" || logical_type == "local-timestamp-micros") {
			return LogicalType::TIMESTAMP;
		}
		if (logical_type == "timestamp-millis" || logical_type == "local-timestamp-millis") {
			return LogicalType::TIMESTAMP_MS;
		}
		if (logical_type == "time-micros") {
			return LogicalType::TIME;
		}
		return LogicalType::BIGINT;
	case AvroKind::FLOAT:
		return LogicalType::FLOAT;
	case AvroKind::DOUBLE:
		return LogicalType::DOUBLE;
	case AvroKind::BYTES:
	case AvroKind::FIXED:
		if (logical_type == "decimal" && precision > 0 && precision <= 38) {
			return LogicalType::DECIMAL(precision, scale);
		}
		return LogicalType::BLOB;
	case AvroKind::STRING:
	case AvroKind::ENUM:
		return LogicalType::VARCHAR;
	case AvroKind::RECORD: {
		child_list_t<LogicalType> children;
		for (auto &f : fields) {
			children.emplace_back(f.name, f.schema->ToLogicalType());
		}
		if (children.empty()) {
			return LogicalType::VARCHAR;
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case AvroKind::ARRAY:
		return LogicalType::LIST(child->ToLogicalType());
	case AvroKind::MAP:
		return LogicalType::MAP(LogicalType::VARCHAR, child->ToLogicalType());
	case AvroKind::UNION: {
		auto inner = NullableInner();
		if (inner) {
			return inner->ToLogicalType();
		}
		return LogicalType::VARCHAR;
	}
	}
	return LogicalType::VARCHAR;
}

//===--------------------------------------------------------------------===//
// Decoder
//===--------------------------------------------------------------------===//
void AvroDecoder::Need(idx_t n) const {
	if (UnsafeNumericCast<idx_t>(end - ptr) < n) {
		throw InvalidInputException("Hudi: truncated Avro data");
	}
}

uint8_t AvroDecoder::ReadByte() {
	Need(1);
	return *ptr++;
}

void AvroDecoder::Skip(idx_t n) {
	Need(n);
	ptr += n;
}

int64_t AvroDecoder::ReadLong() {
	uint64_t result = 0;
	uint32_t shift = 0;
	while (true) {
		auto b = ReadByte();
		result |= static_cast<uint64_t>(b & 0x7F) << shift;
		if (!(b & 0x80)) {
			break;
		}
		shift += 7;
		if (shift > 63) {
			throw InvalidInputException("Hudi: invalid Avro varint");
		}
	}
	return static_cast<int64_t>((result >> 1) ^ (~(result & 1) + 1));
}

string AvroDecoder::ReadBytes() {
	auto len = ReadLong();
	if (len < 0) {
		throw InvalidInputException("Hudi: negative Avro length");
	}
	Need(UnsafeNumericCast<idx_t>(len));
	string result(const_char_ptr_cast(ptr), UnsafeNumericCast<idx_t>(len));
	ptr += len;
	return result;
}

string AvroDecoder::ReadString() {
	return ReadBytes();
}

AvroValue AvroDecoder::Read(const AvroSchema &schema) {
	AvroValue v;
	v.kind = schema.kind;
	v.schema = &schema;
	switch (schema.kind) {
	case AvroKind::NUL:
		break;
	case AvroKind::BOOLEAN:
		v.i = ReadByte() != 0;
		break;
	case AvroKind::INT:
	case AvroKind::LONG:
		v.i = ReadLong();
		break;
	case AvroKind::FLOAT: {
		Need(4);
		float f;
		memcpy(&f, ptr, 4);
		ptr += 4;
		v.d = f;
		break;
	}
	case AvroKind::DOUBLE: {
		Need(8);
		memcpy(&v.d, ptr, 8);
		ptr += 8;
		break;
	}
	case AvroKind::BYTES:
	case AvroKind::STRING:
		v.s = ReadBytes();
		break;
	case AvroKind::FIXED:
		Need(schema.fixed_size);
		v.s.assign(const_char_ptr_cast(ptr), schema.fixed_size);
		ptr += schema.fixed_size;
		break;
	case AvroKind::ENUM:
		v.i = ReadLong();
		if (v.i < 0 || UnsafeNumericCast<idx_t>(v.i) >= schema.symbols.size()) {
			throw InvalidInputException("Hudi: invalid Avro enum index");
		}
		v.s = schema.symbols[UnsafeNumericCast<idx_t>(v.i)];
		break;
	case AvroKind::RECORD:
		v.children.reserve(schema.fields.size());
		for (auto &f : schema.fields) {
			v.children.push_back(Read(*f.schema));
		}
		break;
	case AvroKind::ARRAY:
		while (true) {
			auto count = ReadLong();
			if (count == 0) {
				break;
			}
			if (count < 0) {
				count = -count;
				ReadLong();
			}
			for (int64_t k = 0; k < count; k++) {
				v.children.push_back(Read(*schema.child));
			}
		}
		break;
	case AvroKind::MAP:
		while (true) {
			auto count = ReadLong();
			if (count == 0) {
				break;
			}
			if (count < 0) {
				count = -count;
				ReadLong();
			}
			for (int64_t k = 0; k < count; k++) {
				v.keys.push_back(ReadString());
				v.children.push_back(Read(*schema.child));
			}
		}
		break;
	case AvroKind::UNION: {
		auto idx = ReadLong();
		if (idx < 0 || UnsafeNumericCast<idx_t>(idx) >= schema.branches.size()) {
			throw InvalidInputException("Hudi: invalid Avro union index");
		}
		auto inner = Read(*schema.branches[UnsafeNumericCast<idx_t>(idx)]);
		inner.index = UnsafeNumericCast<idx_t>(idx);
		return inner;
	}
	}
	return v;
}

//===--------------------------------------------------------------------===//
// Values
//===--------------------------------------------------------------------===//
const AvroValue *AvroValue::Get(const string &name) const {
	if (kind != AvroKind::RECORD || !schema) {
		return nullptr;
	}
	for (idx_t i = 0; i < schema->fields.size(); i++) {
		if (schema->fields[i].name == name) {
			return &children[i];
		}
	}
	return nullptr;
}

static hugeint_t BigEndianToHugeint(const string &bytes) {
	if (bytes.empty()) {
		return hugeint_t(0);
	}
	bool negative = (static_cast<uint8_t>(bytes[0]) & 0x80) != 0;
	uint64_t words[2] = {0, 0}; // [0] = upper, [1] = lower
	for (idx_t i = 0; i < 16; i++) {
		uint8_t b = negative ? 0xFF : 0x00;
		if (bytes.size() + i >= 16) {
			b = static_cast<uint8_t>(bytes[bytes.size() + i - 16]);
		}
		auto &w = words[i / 8];
		w = (w << 8) | b;
	}
	hugeint_t result;
	result.upper = static_cast<int64_t>(words[0]);
	result.lower = words[1];
	return result;
}

Value AvroValue::ToValue() const {
	if (!schema) {
		return Value();
	}
	switch (kind) {
	case AvroKind::NUL:
		return Value();
	case AvroKind::BOOLEAN:
		return Value::BOOLEAN(i != 0);
	case AvroKind::INT:
		if (schema->logical_type == "date") {
			return Value::DATE(date_t(UnsafeNumericCast<int32_t>(i)));
		}
		if (schema->logical_type == "time-millis") {
			return Value::TIME(dtime_t(i * 1000));
		}
		return Value::INTEGER(UnsafeNumericCast<int32_t>(i));
	case AvroKind::LONG:
		if (schema->logical_type == "timestamp-micros" || schema->logical_type == "local-timestamp-micros") {
			return Value::TIMESTAMP(timestamp_t(i));
		}
		if (schema->logical_type == "timestamp-millis" || schema->logical_type == "local-timestamp-millis") {
			return Value::TIMESTAMP(timestamp_t(i * 1000));
		}
		if (schema->logical_type == "time-micros") {
			return Value::TIME(dtime_t(i));
		}
		return Value::BIGINT(i);
	case AvroKind::FLOAT:
		return Value::FLOAT(static_cast<float>(d));
	case AvroKind::DOUBLE:
		return Value::DOUBLE(d);
	case AvroKind::STRING:
	case AvroKind::ENUM:
		return Value(s);
	case AvroKind::BYTES:
	case AvroKind::FIXED:
		if (schema->logical_type == "decimal" && schema->precision > 0 && schema->precision <= 38) {
			return Value::DECIMAL(BigEndianToHugeint(s), schema->precision, schema->scale);
		}
		return Value::BLOB(const_data_ptr_cast(s.data()), s.size());
	case AvroKind::RECORD: {
		child_list_t<Value> values;
		for (idx_t k = 0; k < children.size(); k++) {
			values.emplace_back(schema->fields[k].name, children[k].ToValue());
		}
		if (values.empty()) {
			return Value();
		}
		return Value::STRUCT(std::move(values));
	}
	case AvroKind::ARRAY: {
		auto child_type = schema->child->ToLogicalType();
		vector<Value> values;
		for (auto &c : children) {
			values.push_back(c.ToValue());
		}
		return Value::LIST(child_type, std::move(values));
	}
	case AvroKind::MAP: {
		auto child_type = schema->child->ToLogicalType();
		vector<Value> keys_v;
		vector<Value> values;
		for (idx_t k = 0; k < children.size(); k++) {
			keys_v.emplace_back(keys[k]);
			values.push_back(children[k].ToValue());
		}
		return Value::MAP(LogicalType::VARCHAR, child_type, std::move(keys_v), std::move(values));
	}
	case AvroKind::UNION:
		return Value();
	}
	return Value();
}

//===--------------------------------------------------------------------===//
// Container file
//===--------------------------------------------------------------------===//
AvroFile AvroFile::Read(const string &content) {
	AvroFile result;
	AvroDecoder dec(const_data_ptr_cast(content.data()), content.size());
	if (content.size() < 4 || content.compare(0, 3, "Obj") != 0 || content[3] != 1) {
		throw InvalidInputException("Hudi: not an Avro object container file");
	}
	dec.Skip(4);
	// metadata map<bytes>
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
			auto key = dec.ReadString();
			auto val = dec.ReadBytes();
			result.metadata[key] = std::move(val);
		}
	}
	auto schema_entry = result.metadata.find("avro.schema");
	if (schema_entry == result.metadata.end()) {
		throw InvalidInputException("Hudi: Avro file without schema");
	}
	result.schema_json = schema_entry->second;
	result.schema = AvroSchema::Parse(result.schema_json);
	string codec = "null";
	auto codec_entry = result.metadata.find("avro.codec");
	if (codec_entry != result.metadata.end()) {
		codec = codec_entry->second;
	}
	dec.Skip(16);
	while (!dec.AtEnd()) {
		auto count = dec.ReadLong();
		auto size = dec.ReadLong();
		if (size < 0) {
			throw InvalidInputException("Hudi: invalid Avro block size");
		}
		auto data = dec.Position();
		dec.Skip(UnsafeNumericCast<idx_t>(size));
		string inflated;
		const_data_ptr_t block_ptr = data;
		idx_t block_size = UnsafeNumericCast<idx_t>(size);
		if (codec == "deflate") {
			size_t out_len = 0;
			auto out = duckdb_miniz::tinfl_decompress_mem_to_heap(data, block_size, &out_len, 0);
			if (!out) {
				throw InvalidInputException("Hudi: failed to inflate Avro block");
			}
			inflated.assign(const_char_ptr_cast(out), out_len);
			duckdb_miniz::mz_free(out);
			block_ptr = const_data_ptr_cast(inflated.data());
			block_size = inflated.size();
		} else if (codec != "null") {
			throw NotImplementedException("Hudi: unsupported Avro codec '%s'", codec);
		}
		AvroDecoder block(block_ptr, block_size);
		for (int64_t k = 0; k < count; k++) {
			result.records.push_back(block.Read(*result.schema));
		}
		dec.Skip(16);
	}
	return result;
}

} // namespace duckdb
