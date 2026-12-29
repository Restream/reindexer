#include "dbaccess.h"

#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include "base64/base64.h"
#include "core/enums.h"
#include "core/reindexer.h"
#include "core/type_consts.h"
#include "estl/h_vector.h"
#include "net/http/router.h"
#include "requestparams.h"
#include "server/config.h"
#include "server/dbmanager.h"
#include "server/httpserver.h"
#include "server/loggerwrapper.h"
#include "tools/assertrx.h"
#include "tools/errors.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
using namespace std::string_view_literals;

DBAccess::DBAccess(DBManager& dbMgr, const ServerConfig& config, LoggerWrapper& logger) : dbMgr_(dbMgr), config_(config), logger_(logger) {}

int DBAccess::CheckAuth(http::Context& ctx) {
	if (dbMgr_.IsNoSecurity()) {
		return 0;
	}

	AuthContext auth;
	if (auto res = GetAuth(ctx, auth, ""); res != 0) {
		return res;
	}

	auto clientData = std::make_unique<HTTPClientData>();
	clientData->auth = std::move(auth);
	ctx.clientData = std::move(clientData);
	return 0;
}

int DBAccess::GetAuth(http::Context& ctx, AuthContext& auth, const std::string& dbName) const {
	const std::string_view authHeader = ctx.request->headers.Get("authorization");

	if (authHeader.length() < 6) {
		ctx.writer->SetHeader({.name = "WWW-Authenticate"sv, .val = R"(Basic realm="reindexer")"});
		std::ignore = ctx.String(http::StatusUnauthorized, "Forbidden"sv);
		return -1;
	}

	reindexer::h_vector<char, 128> credVec(authHeader.length());
	char* credBuf = &credVec.front();
	Base64decode(credBuf, authHeader.data() + 6);
	char* password = std::strchr(credBuf, ':');
	if (password != nullptr) {
		*password++ = 0;
	}

	auth = AuthContext(credBuf, password ? password : "");
	const auto err = dbMgr_.Login(dbName, auth);
	if (!err.ok()) {
		ctx.writer->SetHeader({.name = "WWW-Authenticate"sv, .val = R"(Basic realm="reindexer")"});
		std::ignore = ctx.String(http::StatusUnauthorized, err.whatStr());
		return -1;
	}

	return 0;
}

AuthContext& DBAccess::GetRequestAuth(const http::Context& ctx, AuthContext& fallback) const {
	if (dbMgr_.IsNoSecurity()) {
		return fallback;
	}
	auto* clientData = dynamic_cast<HTTPClientData*>(ctx.clientData.get());
	if (!clientData) [[unlikely]] {
		throw reindexer::Error(errLogic, "Missing HTTP authentication context");
	}
	return clientData->auth;
}

template <UserRole role>
reindexer::Reindexer DBAccess::GetDB(http::Context& ctx, std::string* dbNameOut) {
	std::string dbName = reindexer::urldecode2(ctx.request->urlParams[0]);

	AuthContext fallback;
	auto& auth = GetRequestAuth(ctx, fallback);

	auto err = dbMgr_.OpenDatabase(dbName, auth, false);
	if (!err.ok()) {
		throw http::HttpStatus(err);
	}
	if (dbNameOut) {
		*dbNameOut = std::move(dbName);
	}

	reindexer::Reindexer* db = nullptr;
	err = auth.GetDB<AuthContext::CalledFrom::HTTPServer>(role, &db);
	if (!err.ok()) {
		throw http::HttpStatus(err);
	}

	assertrx(db);
	std::string_view timeoutHeader = ctx.request->headers.Get("Request-Timeout"sv);
	std::optional<int> timeoutSec;
	if (!timeoutHeader.empty()) {
		timeoutSec = reindexer::try_stoi(timeoutHeader);
		if (!timeoutSec.has_value()) [[unlikely]] {
			logger_.warn("Unable to get integer value from 'Request-Timeout'-header('{}'). Using default value", timeoutHeader);
		}
	}
	std::chrono::seconds timeout;

	if constexpr (role == kUnauthorized || role == kRoleNone) {
		throw reindexer::Error(errLogic, "Unexpected user's role");
	} else if constexpr (role == kRoleDataRead) {
		timeout = timeoutSec.has_value() ? std::chrono::seconds(timeoutSec.value()) : config_.HttpReadTimeout;
	} else if constexpr (role >= kRoleDataWrite) {
		timeout = timeoutSec.has_value() ? std::chrono::seconds(timeoutSec.value()) : config_.HttpWriteTimeout();
	}
	const auto needMaskDSN = reindexer::NeedMaskingDSN(auth.UserRights() < kRoleDBAdmin);
	return db->NeedTraceActivity()
			   ? db->WithContextParams(timeout, needMaskDSN, ctx.request->clientAddr, std::string(ctx.request->headers.Get("User-Agent")))
			   : db->WithContextParams(timeout, needMaskDSN, std::string(), std::string());
}

template <UserRole role>
reindexer::Reindexer DBAccess::GetDBForQuery(http::Context& ctx) {
	const auto sharding = ctx.request->params.Get("sharding"sv, "on"sv);
	return IsParameterSetOn(sharding) ? GetDB<role>(ctx) : GetDB<role>(ctx).WithShardId(ShardingKeyType::ProxyOff, false);
}

template reindexer::Reindexer DBAccess::GetDB<kRoleDataRead>(http::Context&, std::string*);
template reindexer::Reindexer DBAccess::GetDB<kRoleDataWrite>(http::Context&, std::string*);
template reindexer::Reindexer DBAccess::GetDB<kRoleDBAdmin>(http::Context&, std::string*);
template reindexer::Reindexer DBAccess::GetDB<kRoleOwner>(http::Context&, std::string*);

template reindexer::Reindexer DBAccess::GetDBForQuery<kRoleDataRead>(http::Context&);
template reindexer::Reindexer DBAccess::GetDBForQuery<kRoleDataWrite>(http::Context&);
template reindexer::Reindexer DBAccess::GetDBForQuery<kRoleDBAdmin>(http::Context&);

}  // namespace reindexer_server::http_api
