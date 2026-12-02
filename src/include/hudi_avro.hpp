#pragma once

#include "duckdb.hpp"

namespace duckdb {

class JSONValue;

struct AvroSchema;
using AvroSchemaPtr = shared_ptr<AvroSchema>;

enum class AvroKind : uint8_t {
	NUL,
	BOOLEAN,
	INT,
	LONG,
	FLOAT,
	DOUBLE,
	BYTES,
	STRING,
	RECORD,
	ENUM,
	ARRAY,
	MAP,
	UNION,
	FIXED
};

struct AvroField {
	string name;
	AvroSchemaPtr schema;
};

struct AvroSchema {
	AvroKind kind = AvroKind::NUL;
	string name;
	vector<AvroField> fields;      // RECORD
	AvroSchemaPtr child;           // ARRAY items / MAP values
	vector<AvroSchemaPtr> branches; // UNION
	vector<string> symbols;        // ENUM
	idx_t fixed_size = 0;          // FIXED
	string logical_type;           // e.g. decimal, date, timestamp-micros
	uint8_t precision = 0;
	uint8_t scale = 0;

	//! Parse a schema from its JSON text
	static AvroSchemaPtr Parse(const string &json);
	//! Maps to the DuckDB type used when reading data of this schema
	LogicalType ToLogicalType() const;
	//! For a union of [null, T] returns T, otherwise nullptr
	AvroSchemaPtr NullableInner() const;
	bool IsNullable() const;
};

//! Decoded Avro datum
struct AvroValue {
	AvroKind kind = AvroKind::NUL;
	int64_t i = 0;
	double d = 0;
	string s;
	//! ARRAY elements / MAP values / RECORD fields
	vector<AvroValue> children;
	//! MAP keys
	vector<string> keys;
	//! Resolved union branch / enum index
	idx_t index = 0;
	//! Schema node of this value (for converting to DuckDB values); unions are resolved
	const AvroSchema *schema = nullptr;

	bool IsNull() const {
		return kind == AvroKind::NUL;
	}
	const AvroValue *Field(const AvroSchema &record, const string &name) const;
	//! Navigates record fields by name; returns nullptr if absent
	const AvroValue *Get(const string &name) const;
	Value ToValue() const;
};

class AvroDecoder {
public:
	AvroDecoder(const_data_ptr_t data, idx_t size) : ptr(data), end(data + size) {
	}

	int64_t ReadLong();
	bool AtEnd() const {
		return ptr >= end;
	}
	const_data_ptr_t Position() const {
		return ptr;
	}
	void Skip(idx_t n);
	AvroValue Read(const AvroSchema &schema);
	//! Reads a datum directly into the given Value (resolved by schema type) - same as Read(schema).ToValue()
	string ReadString();
	string ReadBytes();
	uint8_t ReadByte();

private:
	void Need(idx_t n) const;

private:
	const_data_ptr_t ptr;
	const_data_ptr_t end;
};

struct AvroFile {
	AvroSchemaPtr schema;
	string schema_json;
	case_insensitive_map_t<string> metadata;
	vector<AvroValue> records;

	//! Reads an Avro object container file held in memory
	static AvroFile Read(const string &content);
};

} // namespace duckdb
