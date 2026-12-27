#include <functional>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/reindexer.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "estl/comparation_result.h"
#include "estl/gift_str.h"
#include "gason/gason.h"
#include "net/http/router.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"
#include "vendor/sort/pdqsort.hpp"

namespace reindexer_server::http_api {
namespace {
using reindexer::ComparationResult;
using reindexer::JsonBuilder;
using namespace std::string_view_literals;

class [[nodiscard]] Metadata final : public IHTTPApi {
public:
	Metadata(DBAccess& dbAccess, ResponseWriter& response) noexcept : dbAccess_(dbAccess), response_(response) {}

	void Attach(http::Router& router) override {
		router.GET<Metadata, &Metadata::getMetaList>("/api/v1/db/:db/namespaces/:ns/metalist", this);
		router.GET<Metadata, &Metadata::getMetaByKey>("/api/v1/db/:db/namespaces/:ns/metabykey/:key", this);
		router.PUT<Metadata, &Metadata::putMetaByKey>("/api/v1/db/:db/namespaces/:ns/metabykey", this);
		router.DELETE<Metadata, &Metadata::deleteMetaByKey>("/api/v1/db/:db/namespaces/:ns/metabykey/:key", this);
	}

private:
	int getMetaList(http::Context& ctx);
	int getMetaByKey(http::Context& ctx);
	int putMetaByKey(http::Context& ctx);
	int deleteMetaByKey(http::Context& ctx);

	DBAccess& dbAccess_;
	ResponseWriter& response_;
};

int Metadata::getMetaList(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	const std::string_view sortOrder = ctx.request->params.Get("sort_order"sv);
	ComparationResult comp = ComparationResult::NotComparable;
	if (sortOrder == "asc"sv) {
		comp = ComparationResult::Lt;
	} else if (sortOrder == "desc"sv) {
		comp = ComparationResult::Gt;
	} else if (!sortOrder.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Invalid `sort_order` parameter"));
	}

	const std::string_view withValParam = ctx.request->params.Get("with_values"sv);
	const bool withValues = IsParameterSetOn(withValParam);
	const std::string_view limitParam = ctx.request->params.Get("limit"sv);
	const std::string_view offsetParam = ctx.request->params.Get("offset"sv);
	const unsigned limit = PrepareLimit(limitParam, 0);
	const unsigned offset = PrepareOffset(offsetParam, 0);

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::vector<std::string> keys;
	auto err = db.EnumMeta(nsName, keys);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	if (comp == ComparationResult::Lt) {
		boost::sort::pdqsort(keys.begin(), keys.end());
	} else if (comp == ComparationResult::Gt) {
		boost::sort::pdqsort(keys.begin(), keys.end(), std::greater<std::string>());
	}
	auto keysIt = keys.begin();
	auto keysEnd = keys.end();
	if (offset >= keys.size()) {
		keysEnd = keysIt;
	} else {
		std::advance(keysIt, offset);
	}
	if (limit > 0 && limit + offset < keys.size()) {
		keysEnd = keysIt;
		std::advance(keysEnd, limit);
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	JsonBuilder builder(ser);
	builder.Put("total_items", keys.size());
	JsonBuilder arrNode = builder.Array("meta");
	for (; keysIt != keysEnd; ++keysIt) {
		auto objNode = arrNode.Object();
		objNode.Put("key", *keysIt);
		if (withValues) {
			std::string value;
			err = db.GetMeta(nsName, *keysIt, value);
			if (!err.ok()) {
				return response_.JsonStatus(ctx, http::HttpStatus(err));
			}
			objNode.Put("value", value);
		}
		objNode.End();
	}
	arrNode.End();
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Metadata::getMetaByKey(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	const std::string key = reindexer::urldecode2(ctx.request->urlParams[2]);
	if (nsName.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	std::string value;
	const auto err = db.GetMeta(nsName, key, value);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	JsonBuilder builder(ser);
	builder.Put("key", key);
	builder.Put("value", value);
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Metadata::putMetaByKey(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}
	try {
		const std::string body = ctx.body->Read();

		gason::JsonParser parser;
		const auto root = parser.Parse(reindexer::giftStr(body));
		const std::string key = root["key"].As<std::string>();
		const std::string value = root["value"].As<std::string>();

		auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);
		const auto err = db.PutMeta(nsName, key, value);
		if (!err.ok()) {
			return response_.Status(ctx, http::HttpStatus(err));
		}
	} catch (const gason::Exception& ex) {
		return response_.Status(ctx, http::HttpStatus(reindexer::Error(errParseJson, "Meta: {}", ex.what())));
	}
	return response_.Status(ctx);
}

int Metadata::deleteMetaByKey(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	const std::string key = reindexer::urldecode2(ctx.request->urlParams[2]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}
	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);
	const auto err = db.DeleteMeta(nsName, key);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return response_.Status(ctx);
}

}  // namespace

ApiPtr MakeMetadataApi(DBAccess& dbAccess, ResponseWriter& response) { return std::make_unique<Metadata>(dbAccess, response); }

}  // namespace reindexer_server::http_api
