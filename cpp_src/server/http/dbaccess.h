#pragma once

#include <string>
#include "core/reindexer.h"
#include "net/http/router.h"
#include "server/dbmanager.h"

namespace reindexer_server {

class LoggerWrapper;
struct ServerConfig;

namespace http_api {

namespace http = reindexer::net::http;

struct [[nodiscard]] HTTPClientData final : public http::ClientData {
	AuthContext auth;
};

class [[nodiscard]] DBAccess final {
public:
	DBAccess(DBManager&, const ServerConfig&, LoggerWrapper&);
	int CheckAuth(http::Context&);
	AuthContext& GetRequestAuth(const http::Context&, AuthContext& fallback) const;
	int GetAuth(http::Context&, AuthContext&, const std::string& dbName) const;
	template <UserRole role>
	reindexer::Reindexer GetDB(http::Context&, std::string* dbNameOut = nullptr);
	template <UserRole role>
	reindexer::Reindexer GetDBForQuery(http::Context&);

private:
	DBManager& dbMgr_;
	const ServerConfig& config_;
	LoggerWrapper& logger_;
};

}  // namespace http_api
}  // namespace reindexer_server
