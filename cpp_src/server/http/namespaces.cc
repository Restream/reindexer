#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/definitions/namespacedef.h"
#include "core/definitions/sortingprioritiestable.h"
#include "core/reindexer.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "estl/comparation_result.h"
#include "estl/gift_str.h"
#include "net/http/router.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"
#include "vendor/sort/pdqsort.hpp"

namespace reindexer_server::http_api {
namespace {
using reindexer::ComparationResult;
using reindexer::JsonBuilder;
using reindexer::NamespaceDef;
using namespace std::string_view_literals;

class [[nodiscard]] Namespaces final : public IHTTPApi {
public:
	Namespaces(DBAccess& dbAccess, ResponseWriter& response) noexcept : dbAccess_(dbAccess), response_(response) {}

	void Attach(http::Router& router) override {
		router.GET<Namespaces, &Namespaces::getProtobufSchema>("/api/v1/db/:db/protobuf_schema", this);
		router.GET<Namespaces, &Namespaces::getNamespaces>("/api/v1/db/:db/namespaces", this);
		router.GET<Namespaces, &Namespaces::getNamespace>("/api/v1/db/:db/namespaces/:ns", this);
		router.POST<Namespaces, &Namespaces::postNamespace>("/api/v1/db/:db/namespaces", this);
		router.DELETE<Namespaces, &Namespaces::deleteNamespace>("/api/v1/db/:db/namespaces/:ns", this);
		router.DELETE<Namespaces, &Namespaces::truncateNamespace>("/api/v1/db/:db/namespaces/:ns/truncate", this);
		router.GET<Namespaces, &Namespaces::renameNamespace>("/api/v1/db/:db/namespaces/:ns/rename/:nns", this);
		router.PUT<Namespaces, &Namespaces::putSchema>("/api/v1/db/:db/namespaces/:ns/schema", this);
		router.GET<Namespaces, &Namespaces::getSchema>("/api/v1/db/:db/namespaces/:ns/schema", this);
	}

private:
	int getProtobufSchema(http::Context& ctx);
	int getNamespaces(http::Context& ctx);
	int getNamespace(http::Context& ctx);
	int postNamespace(http::Context& ctx);
	int deleteNamespace(http::Context& ctx);
	int truncateNamespace(http::Context& ctx);
	int renameNamespace(http::Context& ctx);
	int putSchema(http::Context& ctx);
	int getSchema(http::Context& ctx);

	DBAccess& dbAccess_;
	ResponseWriter& response_;
};

int Namespaces::getProtobufSchema(http::Context& ctx) {
	reindexer::Reindexer db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::vector<std::string> nses;
	for (auto& p : ctx.request->params) {
		if (p.name == "ns"sv || p.name == "ns[]"sv) {
			nses.emplace_back(reindexer::urldecode2(p.val));
		}
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	const auto err = db.GetProtobufSchema(ser, nses);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return ctx.String(http::StatusOK, ser.DetachChunk());
}

int Namespaces::getNamespaces(http::Context& ctx) {
	const std::string_view sortOrder = ctx.request->params.Get("sort_order"sv);
	ComparationResult comp = ComparationResult::NotComparable;
	if (sortOrder == "asc"sv) {
		comp = ComparationResult::Lt;
	} else if (sortOrder == "desc"sv) {
		comp = ComparationResult::Gt;
	} else if (!sortOrder.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Invalid `sort_order` parameter"));
	}

	std::vector<NamespaceDef> nsDefs;
	const auto err = dbAccess_.GetDB<kRoleDataRead>(ctx).EnumNamespaces(nsDefs, reindexer::EnumNamespacesOpts().OnlyNames());
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}

	if (comp != ComparationResult::NotComparable) {
		boost::sort::pdqsort(nsDefs.begin(), nsDefs.end(), [comp](const NamespaceDef& lhs, const NamespaceDef& rhs) {
			return reindexer::collateCompare<CollateASCII>(lhs.name, rhs.name, reindexer::SortingPrioritiesTable()) == comp;
		});
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		JsonBuilder builder(ser);
		builder.Put("total_items", nsDefs.size());
		auto arrNode = builder.Array("items");
		for (auto& nsDef : nsDefs) {
			auto objNode = arrNode.Object();
			objNode.Put("name", nsDef.name);
		}
	}
	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Namespaces::getNamespace(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::vector<NamespaceDef> nsDefs;
	const auto err = db.EnumNamespaces(nsDefs, reindexer::EnumNamespacesOpts().WithFilter(nsName));
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}

	if (nsDefs.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusNotFound, "Namespace is not found"));
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	nsDefs[0].GetJSON(ser);
	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Namespaces::postNamespace(http::Context& ctx) {
	const std::string body = ctx.body->Read();

	NamespaceDef nsdef("");
	auto err = nsdef.FromJSON(reindexer::giftStr(body));
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	err = db.AddNamespace(nsdef);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Namespaces::deleteNamespace(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.DropNamespace(nsName);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Namespaces::truncateNamespace(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.TruncateNamespace(nsName);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Namespaces::renameNamespace(http::Context& ctx) {
	const std::string srcNsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (srcNsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	const std::string dstNsName = reindexer::urldecode2(ctx.request->urlParams[2]);
	if (dstNsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "New namespace name is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.RenameNamespace(srcNsName, dstNsName);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}

	return response_.Status(ctx);
}

int Namespaces::putSchema(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDBAdmin>(ctx);
	const auto err = db.SetSchema(nsName, ctx.body->Read());
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

int Namespaces::getSchema(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::string schema;
	const auto err = db.GetSchema(nsName, JsonSchemaType, schema);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	return ctx.JSON(http::StatusOK, schema.empty() ? "{}"sv : schema);
}

}  // namespace

ApiPtr MakeNamespacesApi(DBAccess& dbAccess, ResponseWriter& response) { return std::make_unique<Namespaces>(dbAccess, response); }

}  // namespace reindexer_server::http_api
