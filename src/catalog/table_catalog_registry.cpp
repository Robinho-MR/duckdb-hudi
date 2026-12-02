#include "catalog/table_catalog.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {
struct Registry {
	mutex lock;
	case_insensitive_map_t<table_catalog_factory_t> catalogs;
	case_insensitive_map_t<string> formats;
};

Registry &GetRegistry() {
	static Registry registry;
	return registry;
}
} // namespace

void TableCatalogRegistry::RegisterCatalog(const string &name, table_catalog_factory_t factory) {
	auto &registry = GetRegistry();
	lock_guard<mutex> guard(registry.lock);
	registry.catalogs[name] = factory;
}

table_catalog_factory_t TableCatalogRegistry::FindCatalog(const string &name) {
	auto &registry = GetRegistry();
	lock_guard<mutex> guard(registry.lock);
	auto entry = registry.catalogs.find(name);
	if (entry == registry.catalogs.end()) {
		string known;
		for (auto &catalog : registry.catalogs) {
			known += (known.empty() ? "" : ", ") + catalog.first;
		}
		throw InvalidInputException("Unknown catalog_type '%s' (available: %s)", name, known);
	}
	return entry->second;
}

void TableCatalogRegistry::RegisterFormat(const string &format, const string &scan_function) {
	auto &registry = GetRegistry();
	lock_guard<mutex> guard(registry.lock);
	registry.formats[format] = scan_function;
}

string TableCatalogRegistry::FindFormatScanFunction(const string &format) {
	auto &registry = GetRegistry();
	lock_guard<mutex> guard(registry.lock);
	auto entry = registry.formats.find(format);
	if (entry == registry.formats.end()) {
		throw NotImplementedException("Table format '%s' is not supported", format);
	}
	return entry->second;
}

} // namespace duckdb
