#pragma once

#include <memory>
#include <string>
#include "dbmanager.h"
#include "http/servercontext.h"
#include "net/http/router.h"

namespace reindexer::net {
class IListener;
namespace ev {
class dynamic_loop;
}
}  // namespace reindexer::net

namespace reindexer_server {

class Prometheus;

namespace http_api {
struct IHTTPApi;
}

struct [[nodiscard]] HTTPClientData final : public reindexer::net::http::ClientData {
	AuthContext auth;
};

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

	http_api::ServerContext context_;
	Prometheus* prometheus_;

	std::unique_ptr<http_api::IHTTPApi> handlers_;
	reindexer::net::http::Router router_;
	std::unique_ptr<reindexer::net::IListener> listener_;
};

}  // namespace reindexer_server
