#include "catalog/table_catalog.hpp"

#include "duckdb/common/file_system.hpp"

namespace duckdb {

namespace {

//! warehouse/<table>/ and warehouse/<namespace>/<table>/, a table being a directory that contains `.hoodie`
class DirectoryCatalog : public TableCatalog {
public:
	DirectoryCatalog(string directory_p, string format_p) : directory(std::move(directory_p)), format(std::move(format_p)) {
	}

	vector<string> ListNamespaces(ClientContext &context) override {
		auto &fs = FileSystem::GetFileSystem(context);
		vector<string> result;
		if (IsTable(fs, directory)) {
			// the directory is a table itself
			result.push_back(string());
			return result;
		}
		result.push_back(string()); // the tables directly in the directory
		for (auto &entry : Directories(fs, directory)) {
			if (!IsTable(fs, fs.JoinPath(directory, entry))) {
				result.push_back(entry);
			}
		}
		return result;
	}

	vector<string> ListTables(ClientContext &context, const string &ns) override {
		auto &fs = FileSystem::GetFileSystem(context);
		auto dir = ns.empty() ? directory : fs.JoinPath(directory, ns);
		vector<string> result;
		if (ns.empty() && IsTable(fs, directory)) {
			auto base = directory;
			while (base.size() > 1 && base.back() == '/') {
				base.pop_back();
			}
			auto slash = base.find_last_of('/');
			result.push_back(slash == string::npos ? base : base.substr(slash + 1));
			return result;
		}
		for (auto &entry : Directories(fs, dir)) {
			if (IsTable(fs, fs.JoinPath(dir, entry))) {
				result.push_back(entry);
			}
		}
		return result;
	}

	CatalogTableInfo LoadTable(ClientContext &context, const string &ns, const string &name) override {
		auto &fs = FileSystem::GetFileSystem(context);
		CatalogTableInfo info;
		info.name = name;
		info.format = format;
		if (ns.empty() && IsTable(fs, directory)) {
			info.location = directory;
			return info;
		}
		info.location = ns.empty() ? fs.JoinPath(directory, name) : fs.JoinPath(fs.JoinPath(directory, ns), name);
		return info;
	}

private:
	static bool IsTable(FileSystem &fs, const string &dir) {
		return fs.FileExists(fs.JoinPath(fs.JoinPath(dir, ".hoodie"), "hoodie.properties"));
	}
	static vector<string> Directories(FileSystem &fs, const string &dir) {
		vector<string> result;
		fs.ListFiles(dir, [&](const string &name, bool is_dir) {
			if (is_dir && !name.empty() && name[0] != '.') {
				result.push_back(name);
			}
		});
		return result;
	}

private:
	string directory;
	string format;
};

} // namespace

unique_ptr<TableCatalog> CreateDirectoryCatalog(ClientContext &context, const string &path,
                                                case_insensitive_map_t<Value> &options) {
	return make_uniq<DirectoryCatalog>(path, "hudi");
}

} // namespace duckdb
