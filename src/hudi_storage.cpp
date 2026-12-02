#include "hudi_functions.hpp"

#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

namespace duckdb {

namespace {

bool IsHudiTable(FileSystem &fs, const string &dir) {
	return fs.FileExists(fs.JoinPath(fs.JoinPath(dir, ".hoodie"), "hoodie.properties"));
}

//! Lists the sub directories of a directory
vector<string> ListDirectories(FileSystem &fs, const string &dir) {
	vector<string> result;
	fs.ListFiles(dir, [&](const string &name, bool is_dir) {
		if (is_dir && !name.empty() && name[0] != '.') {
			result.push_back(name);
		}
	});
	return result;
}

//! Exposes every Hudi table directory below a directory as a view over hudi_scan
class HudiTableGenerator : public DefaultGenerator {
public:
	HudiTableGenerator(Catalog &catalog, SchemaCatalogEntry &schema, string directory_p, vector<string> tables_p)
	    : DefaultGenerator(catalog), schema(schema), directory(std::move(directory_p)), tables(std::move(tables_p)) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override {
		for (auto &table : tables) {
			if (entry_name == Identifier(table)) {
				auto &fs = FileSystem::GetFileSystem(context);
				auto info = make_uniq<CreateViewInfo>();
				info->SetQualifiedName(QualifiedName({Identifier::DefaultSchema()}, Identifier(table)));
				info->sql = StringUtil::Format("SELECT * FROM hudi_scan(%s)", SQLString(fs.JoinPath(directory, table)));
				auto parser = Parser::GetBuiltinParser();
				auto view_info = CreateViewInfo::FromSelect(parser, std::move(info));
				return make_uniq_base<CatalogEntry, ViewCatalogEntry>(catalog, schema, *view_info);
			}
		}
		return nullptr;
	}

	vector<Identifier> GetDefaultEntries() override {
		vector<Identifier> result;
		for (auto &table : tables) {
			result.emplace_back(table);
		}
		return result;
	}

private:
	SchemaCatalogEntry &schema;
	string directory;
	vector<string> tables;
};

void AddTables(Catalog &catalog, DatabaseInstance &db, const string &schema_name, const string &directory,
               vector<string> tables) {
	auto transaction = CatalogTransaction::GetSystemTransaction(db);
	auto &schema = catalog.GetSchema(transaction, Identifier(schema_name));
	auto &catalog_set = schema.Cast<DuckSchemaEntry>().GetCatalogSet(CatalogType::VIEW_ENTRY);
	catalog_set.SetDefaultGenerator(make_uniq<HudiTableGenerator>(catalog, schema, directory, std::move(tables)));
}

unique_ptr<Catalog> HudiAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                               AttachedDatabase &db, const string &name, AttachInfo &info,
                               AttachOptions &attach_options) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto directory = info.path;
	info.path = ":memory:";
	auto catalog = make_uniq<DuckCatalog>(db);
	catalog->Initialize(false);

	vector<string> main_tables;
	if (IsHudiTable(fs, directory)) {
		// attaching a single table: exposed under the catalog name
		auto parent = fs.JoinPath(directory, "..");
		(void)parent;
		auto base = directory;
		while (base.size() > 1 && base.back() == '/') {
			base.pop_back();
		}
		auto slash = base.find_last_of('/');
		auto table_name = slash == string::npos ? base : base.substr(slash + 1);
		auto dir = slash == string::npos ? string(".") : base.substr(0, slash == 0 ? 1 : slash);
		AddTables(*catalog, db.GetDatabase(), Identifier::DefaultSchema().GetIdentifierName(), dir, {table_name});
		return std::move(catalog);
	}
	vector<pair<string, vector<string>>> schemas;
	for (auto &entry : ListDirectories(fs, directory)) {
		auto sub = fs.JoinPath(directory, entry);
		if (IsHudiTable(fs, sub)) {
			main_tables.push_back(entry);
			continue;
		}
		vector<string> tables;
		for (auto &table : ListDirectories(fs, sub)) {
			if (IsHudiTable(fs, fs.JoinPath(sub, table))) {
				tables.push_back(table);
			}
		}
		if (!tables.empty()) {
			schemas.emplace_back(entry, std::move(tables));
		}
	}
	AddTables(*catalog, db.GetDatabase(), Identifier::DefaultSchema().GetIdentifierName(), directory, main_tables);
	auto transaction = CatalogTransaction::GetSystemTransaction(db.GetDatabase());
	for (auto &schema : schemas) {
		CreateSchemaInfo schema_info;
		schema_info.SetQualifiedName(QualifiedName(Identifier(), Identifier(schema.first), Identifier()));
		catalog->CreateSchema(transaction, schema_info);
		AddTables(*catalog, db.GetDatabase(), schema.first, fs.JoinPath(directory, schema.first),
		          std::move(schema.second));
	}
	return std::move(catalog);
}

unique_ptr<TransactionManager> HudiTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                      AttachedDatabase &db, Catalog &catalog) {
	return make_uniq<DuckTransactionManager>(db);
}

class HudiStorageExtension : public StorageExtension {
public:
	HudiStorageExtension() {
		attach = HudiAttach;
		create_transaction_manager = HudiTransactionManager;
	}
};

} // namespace

void HudiFunctions::RegisterStorage(ExtensionLoader &loader) {
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "hudi", make_shared_ptr<HudiStorageExtension>());
}

} // namespace duckdb
