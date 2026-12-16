#include <algorithm>
#include <memory>
#include <string>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/definitions/indexdef.h"
#include "core/definitions/namespacedef.h"
#include "core/reindexer.h"
#include "dbaccess.h"
#include "estl/gift_str.h"
#include "net/http/router.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using reindexer::IndexDef;

class [[nodiscard]] Indexes final : public IHTTPApi {
public:
	Indexes(DBAccess& dbAccess, ResponseWriter& response) noexcept : dbAccess_(dbAccess), response_(response) {}

	void Attach(http::Router& router) override {
		router.GET<Indexes, &Indexes::getIndexes>("/api/v1/db/:db/namespaces/:ns/indexes", this);
		router.POST<Indexes, &Indexes::postIndex>("/api/v1/db/:db/namespaces/:ns/indexes", this);
		router.PUT<Indexes, &Indexes::putIndex>("/api/v1/db/:db/namespaces/:ns/indexes", this);
		router.DELETE<Indexes, &Indexes::deleteIndex>("/api/v1/db/:db/namespaces/:ns/indexes/:idx", this);
	}

private:
	int getIndexes(http::Context& ctx);
	int postIndex(http::Context& ctx);
	int putIndex(http::Context& ctx);
	int deleteIndex(http::Context& ctx);

	DBAccess& dbAccess_;
	ResponseWriter& response_;
};

int Indexes::getIndexes(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::vector<reindexer::NamespaceDef> nsDefs;
	const auto err = db.EnumNamespaces(nsDefs, reindexer::EnumNamespacesOpts().WithFilter(nsName));
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	if (nsDefs.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusNotFound, "Namespace is not found"));
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		reindexer::JsonBuilder builder(ser);
		builder.Put("total_items", nsDefs[0].indexes.size());
		auto arrNode = builder.Array("items");
		for (auto& idxDef : nsDefs[0].indexes) {
			arrNode.Raw("");
			idxDef.GetJSON(ser);
		}
	}

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Indexes::postIndex(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	const std::string json = ctx.body->Read();
	const std::string newIdxName = GetNameFromJson(json);

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);

	std::vector<reindexer::NamespaceDef> nsDefs;
	auto err = db.EnumNamespaces(nsDefs, reindexer::EnumNamespacesOpts().WithFilter(nsName));
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}

	auto indexDef = IndexDef::FromJSON(reindexer::giftStr(json));
	if (!indexDef) {
		return response_.Status(ctx, http::HttpStatus{indexDef.error()});
	}

	if (!nsDefs.empty()) {
		auto& indexes = nsDefs[0].indexes;
		auto foundIndexIt =
			std::find_if(indexes.begin(), indexes.end(), [&newIdxName](const IndexDef& idx) { return idx.Name() == newIdxName; });
		if (foundIndexIt != indexes.end()) {
			return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Index already exists"));
		}
	}

	err = db.AddIndex(nsName, *indexDef);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus{err});
	}

	return response_.Status(ctx);
}

int Indexes::putIndex(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	const std::string body = ctx.body->Read();
	auto indexDef = IndexDef::FromJSON(reindexer::giftStr(body));
	if (!indexDef) {
		return response_.Status(ctx, http::HttpStatus{indexDef.error()});
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.UpdateIndex(nsName, *indexDef);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus{err});
	}
	return response_.Status(ctx);
}

int Indexes::deleteIndex(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	const IndexDef idef{reindexer::urldecode2(ctx.request->urlParams[2])};

	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}
	if (idef.Name().empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Index is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.DropIndex(nsName, idef);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

}  // namespace

ApiPtr MakeIndexesApi(DBAccess& dbAccess, ResponseWriter& response) { return std::make_unique<Indexes>(dbAccess, response); }

}  // namespace reindexer_server::http_api
