#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

namespace duckdb {

enum class HudiInstantState : uint8_t { REQUESTED, INFLIGHT, COMPLETED };

struct HudiInstant {
	//! Requested (start) time, e.g. 20261202053207593
	string time;
	//! Completion time (table version 8+), empty otherwise
	string completion_time;
	string action;
	HudiInstantState state;
	//! Path of the timeline file
	string path;

	bool IsDataAction() const;
};

struct HudiBaseFile {
	string path;
	string file_id;
	string instant;
	idx_t size = 0;
};

struct HudiLogFile {
	string path;
	string file_id;
	//! Instant embedded in the file name
	string instant;
	idx_t version = 0;
	idx_t size = 0;
};

struct HudiFileSlice {
	string partition;
	string file_id;
	//! Base file instant (empty for log-only slices)
	string base_instant;
	string base_path;
	idx_t base_size = 0;
	vector<HudiLogFile> logs;
};

struct HudiFileGroup {
	string partition;
	string file_id;
	vector<HudiBaseFile> bases;
	vector<HudiLogFile> logs;
};

class HudiTableConfig {
public:
	void Parse(const string &content);
	string Get(const string &key, const string &default_value = string()) const;
	bool Has(const string &key) const;
	bool IsMergeOnRead() const;
	idx_t TableVersion() const;
	vector<string> PartitionFields() const;
	vector<string> RecordKeyFields() const;
	const case_insensitive_map_t<string> &Properties() const {
		return props;
	}

private:
	case_insensitive_map_t<string> props;
};

class HudiTable {
public:
	HudiTable(ClientContext &context, const string &base_path);

	const string &BasePath() const {
		return base_path;
	}
	const HudiTableConfig &Config() const {
		return config;
	}
	//! All timeline instants, sorted by (time, state)
	const vector<HudiInstant> &Timeline() const {
		return timeline;
	}
	//! Completed instants that contribute data (commit, deltacommit, replacecommit, ...) with time <= as_of
	vector<HudiInstant> CompletedDataInstants(const string &as_of = string()) const;
	//! Latest completed data instant time <= as_of ("" if none)
	string LatestInstant(const string &as_of = string()) const;

	//! Lists all file groups of the table on disk
	vector<HudiFileGroup> ListFileGroups(ClientContext &context) const;
	//! Latest file slices as of the given instant
	vector<HudiFileSlice> GetFileSlices(ClientContext &context, const string &as_of = string()) const;
	//! File ids replaced by replacecommit/clustering instants (partition -> ids) up to as_of
	unordered_map<string, unordered_set<string>> ReplacedFileIds(ClientContext &context, const string &as_of) const;

	//! Whether partition path segments are the plain column values (simple/complex key generators)
	bool PartitionPathsMatchColumns() const;

	//! Avro schema (JSON) of the latest completed commit up to as_of, empty if none is recorded
	string LatestSchema(ClientContext &context, const string &as_of = string()) const;

	//! Like LatestSchema, but including the _hoodie_* meta fields
	string LatestFullSchema(ClientContext &context, const string &as_of = string()) const;

	//! Reads a file fully into a string
	static string ReadFile(ClientContext &context, const string &path);

public:
	static bool ParseBaseFile(const string &name, HudiBaseFile &result);
	static bool ParseLogFile(const string &name, HudiLogFile &result);

private:
	void LoadTimeline(ClientContext &context);

private:
	string base_path;
	HudiTableConfig config;
	vector<HudiInstant> timeline;
};

} // namespace duckdb
