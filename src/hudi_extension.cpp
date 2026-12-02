#include "duckdb.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "hudi_functions.hpp"

namespace duckdb {

static void LoadRequiredExtension(DatabaseInstance &instance, const string &extension_name) {
	try {
		ExtensionHelper::AutoLoadExtension(instance, extension_name);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw MissingExtensionException("The hudi extension requires the %s extension, but it could not be loaded. "
		                                "Try running \"INSTALL %s; LOAD %s;\" first.\nCause: %s",
		                                extension_name, extension_name, extension_name, error.RawMessage());
	}
	if (!instance.ExtensionIsLoaded(extension_name)) {
		throw MissingExtensionException("The hudi extension requires the %s extension to be loaded!", extension_name);
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	LoadRequiredExtension(loader.GetDatabaseInstance(), "parquet");
	HudiFunctions::Register(loader);
}

class HudiExtension : public Extension {
public:
	void Load(ExtensionLoader &loader) override {
		LoadInternal(loader);
	}
	string Name() override {
		return "hudi";
	}
};

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(hudi, loader) {
	duckdb::LoadInternal(loader);
}
}
