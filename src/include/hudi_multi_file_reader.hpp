#pragma once

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "hudi_table.hpp"

namespace duckdb {

struct HudiScanOptions {
	//! snapshot, read_optimized or incremental
	string query_type = "snapshot";
	//! Upper bound on the instant time (inclusive), empty for the latest
	string as_of;
	//! Incremental queries: exclusive begin instant
	string begin_instant;
	//! Slices with log files (merge-on-read snapshot) are read by the merge query instead
	bool skip_log_slices = false;
};

//! The base files of the file slices of a Hudi table, pruned by partition filters
class HudiMultiFileList : public MultiFileList {
public:
	HudiMultiFileList(ClientContext &context, const string &path);

	//! Resolves the file slices, returns the table schema
	void Bind(ClientContext &context, const HudiScanOptions &options, vector<LogicalType> &types,
	          vector<Identifier> &names);

	unique_ptr<MultiFileList> ComplexFilterPushdown(ClientContext &context, const MultiFileOptions &options,
	                                                MultiFilePushdownInfo &info,
	                                                vector<unique_ptr<Expression>> &filters) const override;
	vector<OpenFileInfo> GetAllFiles() const override;
	FileExpandResult GetExpandResult() const override;
	idx_t GetTotalFileCount() const override;
	unique_ptr<MultiFileList> Copy() const override;

protected:
	OpenFileInfo GetFile(idx_t i) const override;

private:
	string path;
	shared_ptr<HudiTable> table;
	//! Files and the partition each file belongs to
	vector<OpenFileInfo> files;
	vector<idx_t> file_partition;
	vector<string> partitions;
	vector<string> partition_fields;
	bool hive_style = false;
};

struct HudiMultiFileReader : public MultiFileReader {
public:
	static unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &table);

	shared_ptr<MultiFileList> CreateFileList(ClientContext &context, const vector<string> &paths,
	                                         const FileGlobInput &glob_input) override;
	bool Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
	          vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
	bool ParseOption(const Identifier &key, const Value &val, MultiFileOptions &options,
	                 ClientContext &context) override;

private:
	HudiScanOptions scan_options;
	optional_ptr<ClientContext> context_ptr;
};

} // namespace duckdb
