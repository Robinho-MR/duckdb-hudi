#pragma once

#include "duckdb.hpp"

namespace duckdb {

enum class HudiLogBlockType : uint8_t {
	COMMAND = 0,
	DELETE_BLOCK = 1,
	CORRUPT = 2,
	AVRO_DATA = 3,
	HFILE_DATA = 4,
	PARQUET_DATA = 5,
	CDC_DATA = 6
};

struct HudiLogBlock {
	HudiLogBlockType type;
	uint32_t version = 0;
	string instant;
	string target_instant;
	string schema;
	//! COMMAND blocks: 0 = rollback
	int32_t command_type = -1;
	//! Content range inside the file
	idx_t content_offset = 0;
	idx_t content_size = 0;
};

//! Parses the block structure of a Hudi log file held in memory
vector<HudiLogBlock> HudiParseLogBlocks(const string &content, const string &path);

} // namespace duckdb
