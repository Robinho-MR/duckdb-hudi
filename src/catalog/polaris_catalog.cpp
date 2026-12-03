#include "catalog/table_catalog.hpp"

#include <chrono>
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/http_transport_manager.hpp"
#include "duckdb/common/exception/http_exception.hpp"

namespace duckdb {

namespace {

string UrlEncode(const string &input) {
	string result;
	for (auto c : input) {
		if (StringUtil::CharacterIsAlphaNumeric(c) || c == '-' || c == '_' || c == '.' || c == '~') {
			result += c;
		} else {
			result += StringUtil::Format("%%%02X", static_cast<uint8_t>(c));
		}
	}
	return result;
}

//! Catalog speaking the Polaris REST API: Iceberg REST for namespaces and the generic table API for tables
//! (https://polaris.apache.org/), authenticating with a bearer token or OAuth2 client credentials
class PolarisCatalog : public TableCatalog {
public:
	PolarisCatalog(ClientContext &context, string warehouse_p, case_insensitive_map_t<Value> &options)
	    : warehouse(std::move(warehouse_p)) {
		auto endpoint_entry = options.find("endpoint");
		if (endpoint_entry == options.end()) {
			throw InvalidInputException("The polaris catalog requires an ENDPOINT option");
		}
		endpoint = endpoint_entry->second.ToString();
		while (!endpoint.empty() && endpoint.back() == '/') {
			endpoint.pop_back();
		}
		ExtensionHelper::AutoLoadExtension(*context.db, "httpfs");
		if (!context.db->ExtensionIsLoaded("httpfs")) {
			throw MissingExtensionException("The polaris catalog requires the httpfs extension to be loaded!");
		}
		auto token = options.find("token");
		if (token != options.end()) {
			bearer_token = token->second.ToString();
		} else {
			auto client_id = options.find("client_id");
			auto client_secret = options.find("client_secret");
			if (client_id != options.end() && client_secret != options.end()) {
				string token_uri = endpoint + "/api/catalog/v1/oauth/tokens";
				auto uri = options.find("oauth2_server_uri");
				if (uri != options.end()) {
					token_uri = uri->second.ToString();
				}
				string scope = "PRINCIPAL_ROLE:ALL";
				auto scope_entry = options.find("oauth2_scope");
				if (scope_entry != options.end()) {
					scope = scope_entry->second.ToString();
				}
				token_uri_ = token_uri;
				client_id_ = client_id->second.ToString();
				client_secret_ = client_secret->second.ToString();
				scope_ = scope;
				RefreshToken(context);
			}
		}
		auto realm = options.find("polaris_realm");
		if (realm != options.end()) {
			extra_headers.emplace_back("Polaris-Realm", realm->second.ToString());
		}
		// the prefix identifies the catalog (warehouse) in every request path
		prefix = warehouse;
		auto config = Get(context, "/api/catalog/v1/config?warehouse=" + UrlEncode(warehouse));
		auto overrides = config->GetRoot().GetMember("overrides");
		if (overrides.IsValid() && overrides.IsObject()) {
			auto p = overrides.GetMember("prefix");
			if (p.IsValid() && p.IsString()) {
				prefix = p.GetString();
			}
		}
	}

	vector<string> ListNamespaces(ClientContext &context) override {
		vector<string> result;
		auto doc = Get(context, "/api/catalog/v1/" + UrlEncode(prefix) + "/namespaces");
		auto namespaces = doc->GetRoot().GetMember("namespaces");
		if (namespaces.IsValid() && namespaces.IsArray()) {
			namespaces.IterateArray([&](JSONValue ns) {
				vector<string> parts;
				ns.IterateArray([&](JSONValue part) { parts.push_back(part.GetString()); });
				result.push_back(StringUtil::Join(parts, "."));
			});
		}
		return result;
	}

	vector<string> ListTables(ClientContext &context, const string &ns) override {
		vector<string> result;
		string page_token;
		do {
			auto path = GenericTablesPath(ns);
			if (!page_token.empty()) {
				path += "?pageToken=" + UrlEncode(page_token);
			}
			auto doc = Get(context, path);
			auto identifiers = doc->GetRoot().GetMember("identifiers");
			if (identifiers.IsValid() && identifiers.IsArray()) {
				identifiers.IterateArray([&](JSONValue id) { result.push_back(id.GetMember("name").GetString()); });
			}
			page_token.clear();
			auto next = doc->GetRoot().GetMember("next-page-token");
			if (next.IsValid() && next.IsString()) {
				page_token = next.GetString();
			}
		} while (!page_token.empty());
		return result;
	}

	CatalogTableInfo LoadTable(ClientContext &context, const string &ns, const string &name) override {
		auto doc = Get(context, GenericTablesPath(ns) + "/" + UrlEncode(name));
		auto table = doc->GetRoot().GetMember("table");
		if (!table.IsValid() || !table.IsObject()) {
			throw InvalidInputException("Polaris: unexpected response loading table '%s.%s'", ns, name);
		}
		CatalogTableInfo info;
		info.name = name;
		auto format = table.GetMember("format");
		if (format.IsValid() && format.IsString()) {
			info.format = format.GetString();
		}
		auto location = table.GetMember("base-location");
		if (location.IsValid() && location.IsString()) {
			info.location = location.GetString();
		}
		auto properties = table.GetMember("properties");
		if (properties.IsValid() && properties.IsObject()) {
			properties.IterateObject([&](const string &key, JSONValue value) {
				if (value.IsString()) {
					info.properties[key] = value.GetString();
				}
			});
		}
		return info;
	}

private:
	string GenericTablesPath(const string &ns) const {
		// multi-level namespaces are joined with the 0x1F unit separator
		return "/api/catalog/polaris/v1/" + UrlEncode(prefix) + "/namespaces/" +
		       UrlEncode(StringUtil::Replace(ns, ".", "\x1F")) + "/generic-tables";
	}

	void RefreshToken(ClientContext &context) {
		int64_t expires_in = 0;
		bearer_token = FetchToken(context, token_uri_, client_id_, client_secret_, scope_, expires_in);
		// refresh a little early; tokens without an expiry are refreshed after an hour
		auto lifetime = expires_in > 60 ? expires_in - 30 : (expires_in > 0 ? expires_in / 2 : 3600);
		token_expiry = std::chrono::steady_clock::now() + std::chrono::seconds(lifetime);
	}

	unique_ptr<JSONDocument> Get(ClientContext &context, const string &path) {
		lock_guard<mutex> guard(token_lock);
		if (!client_id_.empty() && std::chrono::steady_clock::now() >= token_expiry) {
			RefreshToken(context);
		}
		auto result = Request(context, path, false);
		if (!result) {
			// the token may have been revoked: fetch a new one and retry once
			RefreshToken(context);
			result = Request(context, path, true);
		}
		return result;
	}

	//! Returns nullptr on HTTP 401 when a retry with a new token is possible
	unique_ptr<JSONDocument> Request(ClientContext &context, const string &path, bool final_attempt) {
		HTTPHeaders headers(*context.db);
		headers.Insert("Accept", "application/json");
		if (!bearer_token.empty()) {
			headers.Insert("Authorization", "Bearer " + bearer_token);
		}
		for (auto &header : extra_headers) {
			headers.Insert(header.first, header.second);
		}
		auto url = endpoint + path;
		auto &db = DatabaseInstance::GetDatabase(context);
		auto session = db.config.GetHTTPTransportManager().CreateSession(context, url);
		GetRequestInfo request(url, headers, session.Parameters(), nullptr, nullptr);
		auto response = session.Request(request);
		if (response->status == HTTPStatusCode::Unauthorized_401 && !client_id_.empty() && !final_attempt) {
			return nullptr;
		}
		if (response->status < HTTPStatusCode::OK_200 || response->status >= HTTPStatusCode::MultipleChoices_300) {
			throw HTTPException(StringUtil::Format("Polaris request %s failed with HTTP %d: %s", url,
			                                       static_cast<int>(response->status), response->body));
		}
		return JSONDocument::Parse(response->body.c_str(), response->body.size());
	}

	static string FetchToken(ClientContext &context, const string &uri, const string &client_id,
	                         const string &client_secret, const string &scope, int64_t &expires_in) {
		HTTPHeaders headers(*context.db);
		headers.Insert("Content-Type", "application/x-www-form-urlencoded");
		auto credentials = client_id + ":" + client_secret;
		headers.Insert("Authorization",
		               "Basic " + Blob::ToBase64(string_t(credentials.data(), UnsafeNumericCast<uint32_t>(credentials.size()))));
		string body = "grant_type=client_credentials&scope=" + UrlEncode(scope);
		auto &db = DatabaseInstance::GetDatabase(context);
		auto session = db.config.GetHTTPTransportManager().CreateSession(context, uri);
		PostRequestInfo request(uri, headers, session.Parameters(), reinterpret_cast<const_data_ptr_t>(body.data()),
		                        body.size());
		auto response = session.Request(request);
		response->body = request.buffer_out;
		if (response->status < HTTPStatusCode::OK_200 || response->status >= HTTPStatusCode::MultipleChoices_300) {
			throw InvalidConfigurationException("Could not get an OAuth2 token from %s: HTTP %d: %s", uri,
			                                    static_cast<int>(response->status), response->body);
		}
		auto doc = JSONDocument::Parse(response->body.c_str(), response->body.size());
		auto token = doc->GetRoot().GetMember("access_token");
		if (!token.IsValid() || !token.IsString()) {
			throw InvalidConfigurationException("OAuth2 token response from %s has no access_token", uri);
		}
		auto expiry = doc->GetRoot().GetMember("expires_in");
		expires_in = expiry.IsValid() && expiry.IsInteger() ? expiry.GetSignedInteger() : 0;
		return token.GetString();
	}

private:
	string warehouse;
	string endpoint;
	string prefix;
	string bearer_token;
	mutex token_lock;
	string token_uri_;
	string client_id_;
	string client_secret_;
	string scope_;
	std::chrono::steady_clock::time_point token_expiry;
	vector<pair<string, string>> extra_headers;
};

} // namespace

unique_ptr<TableCatalog> CreatePolarisCatalog(ClientContext &context, const string &path,
                                              case_insensitive_map_t<Value> &options) {
	return make_uniq<PolarisCatalog>(context, path, options);
}

} // namespace duckdb
