#pragma once

#include <memory>
#include <string>
#include "http/ihttpapi.h"
#include "net/http/router.h"

namespace reindexer::net {
class IListener;
}

namespace reindexer_server {

class DBManager;
struct ILoggerConfigurator;
struct IStatsWatcher;
class LoggerWrapper;
class Prometheus;
struct ServerConfig;

namespace http_api {
struct HTTPServices;
}

class [[nodiscard]] HTTPServer final {
public:
	HTTPServer(DBManager& dbMgr, LoggerWrapper& logger, const ServerConfig& serverConfig, ILoggerConfigurator& loggerConfigurator,
			   Prometheus* prometheus = nullptr, IStatsWatcher* statsWatcher = nullptr);
	~HTTPServer();
	HTTPServer(const HTTPServer&) = delete;
	HTTPServer& operator=(const HTTPServer&) = delete;

	void Start(const std::string& addr, reindexer::net::ev::dynamic_loop& loop);
	void Stop();

private:
	void logger(reindexer::net::http::Context& ctx);
	void onResponse(reindexer::net::http::Context& ctx);

	// Connections refer to the router, which holds non-owning pointers to the API objects.
	std::unique_ptr<http_api::HTTPServices> services_;
	Prometheus* prometheus_;
	http_api::ApiList apis_;
	reindexer::net::http::Router router_;
	std::unique_ptr<reindexer::net::IListener> listener_;
};

}  // namespace reindexer_server
