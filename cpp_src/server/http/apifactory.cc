#include "apifactory.h"

#include "dbaccess.h"
#include "queryresultswriter.h"
#include "responsewriter.h"
#include "server/config.h"
#include "servercontext.h"

namespace reindexer_server::http_api {
namespace {

class [[nodiscard]] ApiHandlers final : public IHTTPApi {
public:
	ApiHandlers(ServerContext& server, ev::dynamic_loop& loop)
		: db_(server.dbMgr, server.config, server.logger), response_(server.config), results_(db_, response_) {
		handlers_.emplace_back(MakeWebApi(server.config.WebRoot, response_));
		handlers_.emplace_back(MakeQueriesApi(db_, response_, results_));
		handlers_.emplace_back(MakeDatabasesApi(server.dbMgr, db_, response_, server.statsWatcher));
		handlers_.emplace_back(MakeNamespacesApi(db_, response_));
		handlers_.emplace_back(MakeItemsApi(db_, response_, results_));
		handlers_.emplace_back(MakeIndexesApi(db_, response_));
		handlers_.emplace_back(MakeMetadataApi(db_, response_));
		handlers_.emplace_back(MakeEmbeddersApi(db_, response_));
		handlers_.emplace_back(MakeTransactionsApi(server.dbMgr, db_, response_, results_, server.logger, server.config, loop));
		handlers_.emplace_back(MakeDiagnosticsApi(server.config, server.loggerConfigurator, response_, server.startTs));
		handlers_.emplace_back(MakeLoggingApi(server.loggerConfigurator, response_));
		if (server.config.DebugPprof) {
			handlers_.emplace_back(MakePprofApi());
		}
	}

	void Attach(http::Router& router) override {
		for (auto& handler : handlers_) {
			handler->Attach(router);
		}
		router.Middleware<DBAccess, &DBAccess::CheckAuth>(&db_);
	}

private:
	DBAccess db_;
	ResponseWriter response_;
	QueryResultsWriter results_;
	ApiList handlers_;
};

}  // namespace

ApiPtr MakeApiHandlers(ServerContext& server, ev::dynamic_loop& loop) { return std::make_unique<ApiHandlers>(server, loop); }

}  // namespace reindexer_server::http_api
