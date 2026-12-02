#include "hudi_functions.hpp"

#include "catalog/table_catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/string_util.hpp"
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

//! Exposes the tables of one namespace of a TableCatalog as views over the scan function of their format.
//! Tables are only resolved (LoadTable) when they are first used.
class CatalogTableGenerator : public DefaultGenerator {
public:
	CatalogTableGenerator(Catalog &catalog, SchemaCatalogEntry &schema, shared_ptr<TableCatalog> table_catalog_p,
	                      string ns_p, vector<string> tables_p)
	    : DefaultGenerator(catalog), schema(schema), table_catalog(std::move(table_catalog_p)), ns(std::move(ns_p)),
	      tables(std::move(tables_p)) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override {
		for (auto &table : tables) {
			if (entry_name != Identifier(table)) {
				continue;
			}
			auto table_info = table_catalog->LoadTable(context, ns, table);
			auto scan_function = TableCatalogRegistry::FindFormatScanFunction(table_info.format);
			auto info = make_uniq<CreateViewInfo>();
			info->SetQualifiedName(QualifiedName({Identifier::DefaultSchema()}, Identifier(table)));
			info->sql = StringUtil::Format("SELECT * FROM %s(%s)", scan_function, SQLString(table_info.location));
			auto parser = Parser::GetBuiltinParser();
			auto view_info = CreateViewInfo::FromSelect(parser, std::move(info));
			return make_uniq_base<CatalogEntry, ViewCatalogEntry>(catalog, schema, *view_info);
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
	shared_ptr<TableCatalog> table_catalog;
	string ns;
	vector<string> tables;
};

void AddTables(Catalog &catalog, DatabaseInstance &db, const string &schema_name,
               const shared_ptr<TableCatalog> &table_catalog, const string &ns, vector<string> tables) {
	auto transaction = CatalogTransaction::GetSystemTransaction(db);
	auto &schema = catalog.GetSchema(transaction, Identifier(schema_name));
	auto &catalog_set = schema.Cast<DuckSchemaEntry>().GetCatalogSet(CatalogType::VIEW_ENTRY);
	catalog_set.SetDefaultGenerator(
	    make_uniq<CatalogTableGenerator>(catalog, schema, table_catalog, ns, std::move(tables)));
}

unique_ptr<Catalog> HudiAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                               AttachedDatabase &db, const string &name, AttachInfo &info,
                               AttachOptions &attach_options) {
	case_insensitive_map_t<Value> options;
	for (auto &entry : attach_options.options) {
		options[entry.first] = entry.second;
	}
	string catalog_type = "directory";
	auto type_entry = options.find("catalog_type");
	if (type_entry != options.end()) {
		catalog_type = type_entry->second.ToString();
	}
	auto factory = TableCatalogRegistry::FindCatalog(catalog_type);
	shared_ptr<TableCatalog> table_catalog = factory(context, info.path, options);
	attach_options.options.clear();

	info.path = ":memory:";
	auto catalog = make_uniq<DuckCatalog>(db);
	catalog->Initialize(false);

	auto transaction = CatalogTransaction::GetSystemTransaction(db.GetDatabase());
	for (auto &ns : table_catalog->ListNamespaces(context)) {
		auto tables = table_catalog->ListTables(context, ns);
		if (tables.empty()) {
			continue;
		}
		string schema_name = ns.empty() ? Identifier::DefaultSchema().GetIdentifierName() : ns;
		if (!ns.empty()) {
			CreateSchemaInfo schema_info;
			schema_info.SetQualifiedName(QualifiedName(Identifier(), Identifier(schema_name), Identifier()));
			catalog->CreateSchema(transaction, schema_info);
		}
		AddTables(*catalog, db.GetDatabase(), schema_name, table_catalog, ns, std::move(tables));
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
	TableCatalogRegistry::RegisterFormat("hudi", "hudi_scan");
	TableCatalogRegistry::RegisterCatalog("directory", CreateDirectoryCatalog);
	TableCatalogRegistry::RegisterCatalog("polaris", CreatePolarisCatalog);
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "hudi", make_shared_ptr<HudiStorageExtension>());
}

} // namespace duckdb
