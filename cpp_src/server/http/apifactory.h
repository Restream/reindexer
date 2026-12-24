#pragma once

#include <string>
#include "ihttpapi.h"
#include "tools/clock.h"

namespace reindexer_server {

class DBManager;
struct ILoggerConfigurator;
struct IStatsWatcher;
class LoggerWrapper;
struct ServerConfig;

namespace http_api {

class DBAccess;
class ResponseWriter;
class QueryResultsWriter;
struct ServerContext;

ApiPtr MakeWebApi(const std::string& webRoot, ResponseWriter&);
ApiPtr MakeQueriesApi(DBAccess&, ResponseWriter&, QueryResultsWriter&);
ApiPtr MakeDatabasesApi(DBManager&, DBAccess&, ResponseWriter&, IStatsWatcher*);
ApiPtr MakeNamespacesApi(DBAccess&, ResponseWriter&);
ApiPtr MakeItemsApi(DBAccess&, ResponseWriter&, QueryResultsWriter&);
ApiPtr MakeIndexesApi(DBAccess&, ResponseWriter&);
ApiPtr MakeMetadataApi(DBAccess&, ResponseWriter&);
ApiPtr MakeEmbeddersApi(DBAccess&, ResponseWriter&);
ApiPtr MakeTransactionsApi(DBManager&, DBAccess&, ResponseWriter&, QueryResultsWriter&, LoggerWrapper&, const ServerConfig&,
						   ev::dynamic_loop&);
ApiPtr MakeDiagnosticsApi(const ServerConfig&, ILoggerConfigurator&, ResponseWriter&, reindexer::system_clock_w::time_point startTs);
ApiPtr MakeLoggingApi(ILoggerConfigurator&, ResponseWriter&);
ApiPtr MakePprofApi();

ApiPtr MakeApiHandlers(ServerContext&, ev::dynamic_loop&);

}  // namespace http_api
}  // namespace reindexer_server
