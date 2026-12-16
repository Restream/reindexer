#include "apifactory.h"

#include "server/config.h"
#include "services.h"

namespace reindexer_server::http_api {

ApiList MakeApis(HTTPServices& services, ev::dynamic_loop& loop) {
	ApiList apis;
	apis.reserve(11);
	apis.emplace_back(MakeWebApi(services.webRoot, services.response));
	apis.emplace_back(MakeQueriesApi(services.db, services.response, services.results));
	apis.emplace_back(MakeDatabasesApi(services.dbMgr, services.db, services.response, services.statsWatcher));
	apis.emplace_back(MakeNamespacesApi(services.db, services.response));
	apis.emplace_back(MakeItemsApi(services.db, services.response, services.results));
	apis.emplace_back(MakeIndexesApi(services.db, services.response));
	apis.emplace_back(MakeMetadataApi(services.db, services.response));
	apis.emplace_back(
		MakeTransactionsApi(services.dbMgr, services.db, services.response, services.results, services.logger, services.config, loop));
	apis.emplace_back(MakeDiagnosticsApi(services.config, services.loggerConfigurator, services.response, services.startTs));
	apis.emplace_back(MakeLoggingApi(services.loggerConfigurator, services.response));
	if (services.config.DebugPprof) {
		apis.emplace_back(MakePprofApi());
	}
	return apis;
}

}  // namespace reindexer_server::http_api
