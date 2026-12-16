#pragma once

#include <string>
#include "dbaccess.h"
#include "queryresultswriter.h"
#include "responsewriter.h"
#include "server/config.h"
#include "server/loggerwrapper.h"
#include "tools/clock.h"
#include "tools/fsops.h"

namespace reindexer_server {

struct ILoggerConfigurator;
struct IStatsWatcher;

namespace http_api {

struct [[nodiscard]] HTTPServices {
	HTTPServices(DBManager& dbMgr, LoggerWrapper& httpLogger, const ServerConfig& config, ILoggerConfigurator& loggerConfigurator,
				 IStatsWatcher* statsWatcher)
		: dbMgr(dbMgr),
		  config(config),
		  loggerConfigurator(loggerConfigurator),
		  statsWatcher(statsWatcher),
		  logger(httpLogger),
		  startTs(reindexer::system_clock_w::now()),
		  webRoot(reindexer::fs::JoinPath(config.WebRoot, "")),
		  db(dbMgr, config, logger),
		  response(config),
		  results(db, response) {}

	DBManager& dbMgr;
	const ServerConfig& config;
	ILoggerConfigurator& loggerConfigurator;
	IStatsWatcher* statsWatcher;
	LoggerWrapper logger;
	const reindexer::system_clock_w::time_point startTs;
	const std::string webRoot;

	DBAccess db;
	ResponseWriter response;
	QueryResultsWriter results;
};

}  // namespace http_api
}  // namespace reindexer_server
