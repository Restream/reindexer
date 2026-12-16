#include <memory>
#include <string>
#include <string_view>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/dbconfig.h"
#include "core/definitions/sortingprioritiestable.h"
#include "core/tag_name_index.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "estl/comparation_result.h"
#include "net/http/router.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "server/statscollect/istatswatcher.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"
#include "vendor/sort/pdqsort.hpp"

namespace reindexer_server::http_api {
namespace {
using reindexer::ComparationResult;
using reindexer::JsonBuilder;
using namespace std::string_view_literals;

class [[nodiscard]] Databases final : public IHTTPApi {
public:
	Databases(DBManager& dbMgr, DBAccess& dbAccess, ResponseWriter& response, IStatsWatcher* statsWatcher) noexcept
		: dbMgr_(dbMgr), dbAccess_(dbAccess), response_(response), statsWatcher_(statsWatcher) {}

	void Attach(http::Router& router) override {
		router.GET<Databases, &Databases::getDatabases>("/api/v1/db", this);
		router.POST<Databases, &Databases::postDatabase>("/api/v1/db", this);
		router.DELETE<Databases, &Databases::deleteDatabase>("/api/v1/db/:db", this);
		router.GET<Databases, &Databases::getRole>("/api/v1/user/role", this);
		router.GET<Databases, &Databases::getDefaultConfigs>("/api/v1/db/default_configs", this);
	}

private:
	int getDatabases(http::Context& ctx);
	int postDatabase(http::Context& ctx);
	int deleteDatabase(http::Context& ctx);
	int getRole(http::Context& ctx);
	int getDefaultConfigs(http::Context& ctx);

	DBManager& dbMgr_;
	DBAccess& dbAccess_;
	ResponseWriter& response_;
	IStatsWatcher* statsWatcher_;
};

int Databases::getDatabases(http::Context& ctx) {
	const std::string_view sortOrder = ctx.request->params.Get("sort_order"sv);
	ComparationResult comp = ComparationResult::NotComparable;
	if (sortOrder == "asc"sv) {
		comp = ComparationResult::Lt;
	} else if (sortOrder == "desc"sv) {
		comp = ComparationResult::Gt;
	} else if (!sortOrder.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Invalid `sort_order` parameter"));
	}

	auto dbs = dbMgr_.EnumDatabases();

	if (comp != ComparationResult::NotComparable) {
		boost::sort::pdqsort(dbs.begin(), dbs.end(), [comp](const std::string& lhs, const std::string& rhs) {
			return reindexer::collateCompare<CollateASCII>(lhs, rhs, reindexer::SortingPrioritiesTable()) == comp;
		});
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		JsonBuilder builder(ser);
		builder.Put("total_items", dbs.size());
		auto arrNode = builder.Array("items");
		for (auto& db : dbs) {
			arrNode.Put(reindexer::TagName::Empty(), db);
		}
	}

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Databases::postDatabase(http::Context& ctx) {
	const std::string newDbName = GetNameFromJson(ctx.body->Read());

	auto dbs = dbMgr_.EnumDatabases();
	for (auto& db : dbs) {
		if (db == newDbName) {
			return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Database already exists"));
		}
	}

	AuthContext fallback;
	auto& auth = dbAccess_.GetRequestAuth(ctx, fallback);

	const auto err = dbMgr_.OpenDatabase(newDbName, auth, true);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Databases::deleteDatabase(http::Context& ctx) {
	const std::string dbName = reindexer::urldecode2(ctx.request->urlParams[0]);

	AuthContext fallback;
	auto& auth = dbAccess_.GetRequestAuth(ctx, fallback);

	auto err = dbMgr_.Login(dbName, auth);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusUnauthorized, err.whatStr()));
	}

	if (statsWatcher_) {
		// Avoid database access from the stats collecting thread during database drop
		auto statsSuspend = statsWatcher_->SuspendStatsThread();
		err = dbMgr_.DropDatabase(auth);
	} else {
		err = dbMgr_.DropDatabase(auth);
	}
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Databases::getRole(http::Context& ctx) {
	auto writeRole = [&](UserRole role) {
		auto ser = response_.MakeRestrictedWrSerializer(ctx);
		JsonBuilder builder(ser);
		builder.Put("user_role", UserRoleName(role));
		builder.End();
		return ctx.JSON(http::StatusOK, ser.DetachChunk());
	};

	if (dbMgr_.IsNoSecurity()) {
		return writeRole(kRoleOwner);
	}

	AuthContext auth;
	auto res = dbAccess_.GetAuth(ctx, auth, "*");
	return res != 0 ? res : writeRole(auth.UserRights());
}

int Databases::getDefaultConfigs(http::Context& ctx) {
	std::string_view configType = ctx.request->params.Get("type"sv);
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	JsonBuilder builder(ser);

	if (reindexer::Error ret = reindexer::GetDefaultConfigs(configType, builder); !ret.ok()) {
		return response_.Status(ctx, http::HttpStatus(ret));
	}
	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

}  // namespace

ApiPtr MakeDatabasesApi(DBManager& dbMgr, DBAccess& dbAccess, ResponseWriter& response, IStatsWatcher* statsWatcher) {
	return std::make_unique<Databases>(dbMgr, dbAccess, response, statsWatcher);
}

}  // namespace reindexer_server::http_api
