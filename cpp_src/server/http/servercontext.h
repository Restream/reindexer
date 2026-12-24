#pragma once

#include "server/loggerwrapper.h"
#include "tools/clock.h"

namespace reindexer_server {

class DBManager;
struct ILoggerConfigurator;
struct IStatsWatcher;
struct ServerConfig;

namespace http_api {

struct [[nodiscard]] ServerContext {
	DBManager& dbMgr;
	LoggerWrapper logger;
	const ServerConfig& config;
	ILoggerConfigurator& loggerConfigurator;
	IStatsWatcher* statsWatcher;
	const reindexer::system_clock_w::time_point startTs = reindexer::system_clock_w::now();
};

}  // namespace http_api
}  // namespace reindexer_server
