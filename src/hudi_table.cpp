#include "hudi_table.hpp"

#include "hudi_avro.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>

namespace duckdb {

static const char *HOODIE_DIR = ".hoodie";

bool HudiInstant::IsDataAction() const {
	return action == "commit" || action == "deltacommit" || action == "replacecommit" || action == "clustering" ||
	       action == "compaction";
}

//===--------------------------------------------------------------------===//
// Config
//===--------------------------------------------------------------------===//
void HudiTableConfig::Parse(const string &content) {
	for (auto &line : StringUtil::Split(content, '\n')) {
		auto trimmed = line;
		StringUtil::Trim(trimmed);
		if (trimmed.empty() || trimmed[0] == '#' || trimmed[0] == '!') {
			continue;
		}
		auto eq = trimmed.find('=');
		if (eq == string::npos) {
			continue;
		}
		auto key = trimmed.substr(0, eq);
		auto value = trimmed.substr(eq + 1);
		StringUtil::Trim(key);
		StringUtil::Trim(value);
		// java properties escapes
		string unescaped;
		for (idx_t i = 0; i < value.size(); i++) {
			if (value[i] == '\\' && i + 1 < value.size()) {
				i++;
			}
			unescaped += value[i];
		}
		props[key] = unescaped;
	}
}

string HudiTableConfig::Get(const string &key, const string &default_value) const {
	auto entry = props.find(key);
	return entry == props.end() ? default_value : entry->second;
}

bool HudiTableConfig::Has(const string &key) const {
	return props.find(key) != props.end();
}

bool HudiTableConfig::IsMergeOnRead() const {
	return StringUtil::CIEquals(Get("hoodie.table.type"), "MERGE_ON_READ");
}

idx_t HudiTableConfig::TableVersion() const {
	auto v = Get("hoodie.table.version", "6");
	return UnsafeNumericCast<idx_t>(std::atoll(v.c_str()));
}

static vector<string> SplitFields(const string &value) {
	vector<string> result;
	for (auto &part : StringUtil::Split(value, ',')) {
		auto f = part;
		StringUtil::Trim(f);
		if (!f.empty()) {
			// "field:type" key generator notation
			auto colon = f.find(':');
			if (colon != string::npos) {
				f = f.substr(0, colon);
			}
			result.push_back(f);
		}
	}
	return result;
}

vector<string> HudiTableConfig::PartitionFields() const {
	return SplitFields(Get("hoodie.table.partition.fields"));
}

vector<string> HudiTableConfig::RecordKeyFields() const {
	return SplitFields(Get("hoodie.table.recordkey.fields"));
}

//===--------------------------------------------------------------------===//
// Table
//===--------------------------------------------------------------------===//
string HudiTable::ReadFile(ClientContext &context, const string &path) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	auto size = handle->GetFileSize();
	string result(size, '\0');
	if (size > 0) {
		handle->Read(context, &result[0], size, 0);
	}
	return result;
}

HudiTable::HudiTable(ClientContext &context, const string &base_path_p) : base_path(base_path_p) {
	auto &fs = FileSystem::GetFileSystem(context);
	while (base_path.size() > 1 && base_path.back() == '/') {
		base_path.pop_back();
	}
	auto props_path = fs.JoinPath(fs.JoinPath(base_path, HOODIE_DIR), "hoodie.properties");
	if (!fs.FileExists(props_path)) {
		throw IOException("Not a Hudi table: '%s' does not exist", props_path);
	}
	config.Parse(ReadFile(context, props_path));
	LoadTimeline(context);
}

static bool ParseInstantFile(const string &name, HudiInstant &result) {
	// v8: <requested>_<completed>.<action>  |  <requested>.<action>.inflight/.requested
	// v6: <time>.<action>  |  <time>.<action>.inflight/.requested
	auto dot = name.find('.');
	if (dot == string::npos || dot == 0) {
		return false;
	}
	auto head = name.substr(0, dot);
	auto rest = name.substr(dot + 1);
	for (idx_t i = 0; i < head.size(); i++) {
		if (!StringUtil::CharacterIsDigit(head[i]) && head[i] != '_') {
			return false;
		}
	}
	auto us = head.find('_');
	result.completion_time.clear();
	if (us != string::npos) {
		result.time = head.substr(0, us);
		result.completion_time = head.substr(us + 1);
	} else {
		result.time = head;
	}
	result.state = HudiInstantState::COMPLETED;
	if (rest == "inflight" || rest == "requested") {
		// plain "commit" actions omit the action from pending instant names
		result.state = rest == "inflight" ? HudiInstantState::INFLIGHT : HudiInstantState::REQUESTED;
		result.action = "commit";
		return true;
	}
	if (StringUtil::EndsWith(rest, ".inflight")) {
		result.state = HudiInstantState::INFLIGHT;
		rest = rest.substr(0, rest.size() - 9);
	} else if (StringUtil::EndsWith(rest, ".requested")) {
		result.state = HudiInstantState::REQUESTED;
		rest = rest.substr(0, rest.size() - 10);
	}
	if (rest.empty() || rest.find('.') != string::npos) {
		return false;
	}
	result.action = rest;
	return true;
}

void HudiTable::LoadTimeline(ClientContext &context) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto hoodie = fs.JoinPath(base_path, HOODIE_DIR);
	vector<string> dirs;
	dirs.push_back(hoodie);
	auto timeline_dir = config.Get("hoodie.timeline.path", "timeline");
	if (config.TableVersion() >= 8) {
		dirs.push_back(fs.JoinPath(hoodie, timeline_dir));
	}
	for (auto &dir : dirs) {
		fs.ListFiles(dir, [&](const string &name, bool is_dir) {
			if (is_dir) {
				return;
			}
			HudiInstant instant;
			if (!ParseInstantFile(name, instant)) {
				return;
			}
			instant.path = fs.JoinPath(dir, name);
			timeline.push_back(std::move(instant));
		});
	}
	std::sort(timeline.begin(), timeline.end(), [](const HudiInstant &a, const HudiInstant &b) {
		if (a.time != b.time) {
			return a.time < b.time;
		}
		return static_cast<uint8_t>(a.state) < static_cast<uint8_t>(b.state);
	});
}

vector<HudiInstant> HudiTable::CompletedDataInstants(const string &as_of) const {
	vector<HudiInstant> result;
	for (auto &instant : timeline) {
		if (instant.state != HudiInstantState::COMPLETED || !instant.IsDataAction()) {
			continue;
		}
		if (!as_of.empty() && instant.time > as_of) {
			continue;
		}
		result.push_back(instant);
	}
	return result;
}

string HudiTable::LatestInstant(const string &as_of) const {
	string latest;
	for (auto &instant : timeline) {
		if (instant.state == HudiInstantState::COMPLETED && instant.IsDataAction() &&
		    (as_of.empty() || instant.time <= as_of) && instant.time > latest) {
			latest = instant.time;
		}
	}
	return latest;
}

//===--------------------------------------------------------------------===//
// File listing
//===--------------------------------------------------------------------===//
bool HudiTable::ParseBaseFile(const string &name, HudiBaseFile &result) {
	// <fileId>_<writeToken>_<instant>.<ext>
	if (name.empty() || name[0] == '.') {
		return false;
	}
	auto dot = name.rfind('.');
	if (dot == string::npos) {
		return false;
	}
	auto ext = name.substr(dot + 1);
	if (ext != "parquet" && ext != "orc" && ext != "hfile") {
		return false;
	}
	auto stem = name.substr(0, dot);
	auto last = stem.rfind('_');
	if (last == string::npos) {
		return false;
	}
	auto prev = stem.rfind('_', last - 1);
	if (prev == string::npos || last == 0) {
		return false;
	}
	result.file_id = stem.substr(0, prev);
	result.instant = stem.substr(last + 1);
	return !result.file_id.empty() && !result.instant.empty();
}

bool HudiTable::ParseLogFile(const string &name, HudiLogFile &result) {
	// .<fileId>_<instant>.log.<version>[_<writeToken>]
	if (name.size() < 2 || name[0] != '.') {
		return false;
	}
	auto log_pos = name.find(".log.");
	if (log_pos == string::npos) {
		return false;
	}
	auto stem = name.substr(1, log_pos - 1);
	auto us = stem.rfind('_');
	if (us == string::npos || us == 0) {
		return false;
	}
	result.file_id = stem.substr(0, us);
	result.instant = stem.substr(us + 1);
	auto tail = name.substr(log_pos + 5);
	auto us2 = tail.find('_');
	auto version = us2 == string::npos ? tail : tail.substr(0, us2);
	if (version.empty()) {
		return false;
	}
	for (auto c : version) {
		if (!StringUtil::CharacterIsDigit(c)) {
			return false;
		}
	}
	result.version = UnsafeNumericCast<idx_t>(std::atoll(version.c_str()));
	return true;
}

vector<HudiFileGroup> HudiTable::ListFileGroups(ClientContext &context) const {
	auto &fs = FileSystem::GetFileSystem(context);
	unordered_map<string, idx_t> index;
	vector<HudiFileGroup> groups;
	vector<string> stack;
	stack.push_back(string());
	while (!stack.empty()) {
		auto partition = std::move(stack.back());
		stack.pop_back();
		auto dir = partition.empty() ? base_path : fs.JoinPath(base_path, partition);
		fs.ListFiles(dir, [&](OpenFileInfo &info) {
			auto name = info.path;
			auto slash = name.find_last_of('/');
			if (slash != string::npos) {
				name = name.substr(slash + 1);
			}
			if (name.empty()) {
				return;
			}
			bool is_dir = FileSystem::IsDirectory(info);
			if (is_dir) {
				if (name == HOODIE_DIR || StringUtil::StartsWith(name, ".hoodie")) {
					return;
				}
				stack.push_back(partition.empty() ? name : partition + "/" + name);
				return;
			}
			HudiBaseFile base;
			HudiLogFile log;
			bool is_base = ParseBaseFile(name, base);
			bool is_log = !is_base && ParseLogFile(name, log);
			if (!is_base && !is_log) {
				return;
			}
			auto full_path = fs.JoinPath(dir, name);
			auto &file_id = is_base ? base.file_id : log.file_id;
			auto key = partition + "\x01" + file_id;
			auto entry = index.find(key);
			if (entry == index.end()) {
				entry = index.emplace(key, groups.size()).first;
				groups.emplace_back();
				groups.back().partition = partition;
				groups.back().file_id = file_id;
			}
			auto &group = groups[entry->second];
			idx_t size = 0;
			if (info.extended_info) {
				auto size_entry = info.extended_info->options.find("file_size");
				if (size_entry != info.extended_info->options.end()) {
					size = UnsafeNumericCast<idx_t>(size_entry->second.GetValue<int64_t>());
				}
			}
			if (is_base) {
				base.path = full_path;
				base.size = size;
				group.bases.push_back(std::move(base));
			} else {
				log.path = full_path;
				log.size = size;
				group.logs.push_back(std::move(log));
			}
		});
	}
	return groups;
}

unordered_map<string, unordered_set<string>> HudiTable::ReplacedFileIds(ClientContext &context,
                                                                         const string &as_of) const {
	unordered_map<string, unordered_set<string>> result;
	for (auto &instant : timeline) {
		if (instant.state != HudiInstantState::COMPLETED || (instant.action != "replacecommit" && instant.action != "clustering")) {
			continue;
		}
		if (!as_of.empty() && instant.time > as_of) {
			continue;
		}
		auto content = ReadFile(context, instant.path);
		if (content.empty()) {
			continue;
		}
		if (content[0] == '{') {
			auto doc = JSONDocument::Parse(content.c_str(), content.size());
			auto map = doc->GetRoot().GetMember("partitionToReplaceFileIds");
			if (map.IsValid() && map.IsObject()) {
				map.IterateObject([&](const string &partition, JSONValue ids) {
					if (!ids.IsArray()) {
						return;
					}
					ids.IterateArray([&](JSONValue id) { result[partition].insert(id.GetString()); });
				});
			}
		} else {
			auto file = AvroFile::Read(content);
			for (auto &rec : file.records) {
				auto map = rec.Get("partitionToReplaceFileIds");
				if (!map || map->IsNull()) {
					continue;
				}
				for (idx_t k = 0; k < map->children.size(); k++) {
					for (auto &id : map->children[k].children) {
						result[map->keys[k]].insert(id.s);
					}
				}
			}
		}
	}
	return result;
}

bool HudiTable::PartitionPathsMatchColumns() const {
	auto key_class = StringUtil::Lower(config.Get("hoodie.table.keygenerator.class"));
	auto key_type = StringUtil::Upper(config.Get("hoodie.table.keygenerator.type"));
	if (StringUtil::CIEquals(config.Get("hoodie.datasource.write.partitionpath.urlencode", "false"), "true")) {
		return false;
	}
	if (!key_class.empty()) {
		return StringUtil::Contains(key_class, "simplekeygenerator") ||
		       StringUtil::Contains(key_class, "complexkeygenerator") ||
		       StringUtil::Contains(key_class, "nonpartitionedkeygenerator");
	}
	if (!key_type.empty()) {
		return key_type == "SIMPLE" || key_type == "COMPLEX" || key_type == "NON_PARTITION";
	}
	return true;
}

string HudiTable::LatestSchema(ClientContext &context, const string &as_of) const {
	auto instants = CompletedDataInstants(as_of);
	for (auto it = instants.rbegin(); it != instants.rend(); ++it) {
		auto content = ReadFile(context, it->path);
		if (content.empty()) {
			continue;
		}
		if (content[0] == '{') {
			auto doc = JSONDocument::Parse(content.c_str(), content.size());
			auto extra = doc->GetRoot().GetMember("extraMetadata");
			if (extra.IsValid() && extra.IsObject()) {
				auto schema = extra.GetMember("schema");
				if (schema.IsValid() && schema.IsString() && !schema.GetString().empty()) {
					return schema.GetString();
				}
			}
		} else {
			auto file = AvroFile::Read(content);
			for (auto &rec : file.records) {
				auto map = rec.Get("extraMetadata");
				if (!map || map->IsNull()) {
					continue;
				}
				for (idx_t k = 0; k < map->children.size(); k++) {
					if (map->keys[k] == "schema" && !map->children[k].s.empty()) {
						return map->children[k].s;
					}
				}
			}
		}
	}
	return string();
}

string HudiTable::LatestFullSchema(ClientContext &context, const string &as_of) const {
	auto schema_json = LatestSchema(context, as_of);
	if (schema_json.empty()) {
		return schema_json;
	}
	auto schema = AvroSchema::Parse(schema_json);
	bool populate_meta_fields = !StringUtil::CIEquals(config.Get("hoodie.populate.meta.fields", "true"), "false");
	if (populate_meta_fields && !schema->fields.empty() && schema->fields[0].name != "_hoodie_commit_time") {
		// the commit metadata records the schema without the meta fields
		static const char *META_FIELDS = "{\"name\":\"_hoodie_commit_time\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_commit_seqno\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_record_key\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_partition_path\",\"type\":[\"null\",\"string\"]},"
		                                 "{\"name\":\"_hoodie_file_name\",\"type\":[\"null\",\"string\"]},";
		auto pos = schema_json.find("\"fields\"");
		pos = pos == string::npos ? pos : schema_json.find('[', pos);
		if (pos == string::npos) {
			throw InvalidInputException("Hudi: unexpected table schema");
		}
		schema_json.insert(pos + 1, META_FIELDS);
	}
	return schema_json;
}

vector<HudiFileSlice> HudiTable::GetFileSlices(ClientContext &context, const string &as_of) const {
	unordered_set<string> completed;
	for (auto &instant : CompletedDataInstants(as_of)) {
		completed.insert(instant.time);
	}
	auto replaced = ReplacedFileIds(context, as_of);
	auto groups = ListFileGroups(context);
	vector<HudiFileSlice> slices;
	for (auto &group : groups) {
		auto rep = replaced.find(group.partition);
		if (rep != replaced.end() && rep->second.count(group.file_id)) {
			continue;
		}
		const HudiBaseFile *best = nullptr;
		for (auto &base : group.bases) {
			if (!completed.count(base.instant)) {
				continue;
			}
			if (!best || base.instant > best->instant) {
				best = &base;
			}
		}
		HudiFileSlice slice;
		slice.partition = group.partition;
		slice.file_id = group.file_id;
		string slice_start;
		if (best) {
			slice.base_instant = best->instant;
			slice.base_path = best->path;
			slice.base_size = best->size;
			slice_start = best->instant;
		}
		for (auto &log : group.logs) {
			if (log.instant < slice_start) {
				continue;
			}
			// log files of a base instant that is not the latest belong to the latest slice only if newer
			slice.logs.push_back(log);
		}
		std::sort(slice.logs.begin(), slice.logs.end(), [](const HudiLogFile &a, const HudiLogFile &b) {
			if (a.instant != b.instant) {
				return a.instant < b.instant;
			}
			return a.version < b.version;
		});
		if (!best && slice.logs.empty()) {
			continue;
		}
		slices.push_back(std::move(slice));
	}
	std::sort(slices.begin(), slices.end(), [](const HudiFileSlice &a, const HudiFileSlice &b) {
		if (a.partition != b.partition) {
			return a.partition < b.partition;
		}
		return a.file_id < b.file_id;
	});
	return slices;
}

} // namespace duckdb
