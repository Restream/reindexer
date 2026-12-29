#pragma once

#include <string>
#include "server/dbmanager.h"

namespace reindexer {
class Reindexer;
namespace net::http {
struct Context;
}  // namespace net::http
}  // namespace reindexer

namespace reindexer_server {

class LoggerWrapper;
struct ServerConfig;

namespace http_api {

namespace http = reindexer::net::http;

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
