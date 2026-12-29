#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/enums.h"
#include "core/id_type.h"
#include "core/item.h"
#include "core/query/fields_names_filter.h"
#include "core/query/query.h"
#include "core/queryresults/queryresults.h"
#include "core/reindexer.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "net/http/router.h"
#include "queryresultswriter.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "server/outputparameters.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using namespace std::string_view_literals;

class [[nodiscard]] Items final : public IHTTPApi {
public:
	Items(DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results) noexcept
		: dbAccess_(dbAccess), response_(response), results_(results) {}

	void Attach(http::Router& router) override {
		router.GET<Items, &Items::getItems>("/api/v1/db/:db/namespaces/:ns/items", this);
		router.PUT<Items, &Items::putItems>("/api/v1/db/:db/namespaces/:ns/items", this);
		router.POST<Items, &Items::postItems>("/api/v1/db/:db/namespaces/:ns/items", this);
		router.PATCH<Items, &Items::patchItems>("/api/v1/db/:db/namespaces/:ns/items", this);
		router.DELETE<Items, &Items::deleteItems>("/api/v1/db/:db/namespaces/:ns/items", this);
	}

private:
	int getItems(http::Context& ctx);
	int putItems(http::Context& ctx);
	int postItems(http::Context& ctx);
	int patchItems(http::Context& ctx);
	int deleteItems(http::Context& ctx);

	int modifyItems(http::Context& ctx, ItemModifyMode mode);
	int modifyItemsJSON(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode);
	int modifyItemsMsgPack(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode);
	int modifyItemsProtobuf(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode);
	reindexer::Error modifyItem(reindexer::Reindexer& db, std::string_view nsName, reindexer::Item& item, ItemModifyMode mode) noexcept;
	reindexer::Error modifyItem(reindexer::Reindexer& db, std::string_view nsName, reindexer::Item& item, reindexer::QueryResults& qr,
								ItemModifyMode mode) noexcept;

	DBAccess& dbAccess_;
	ResponseWriter& response_;
	QueryResultsWriter& results_;
};

int Items::getItems(http::Context& ctx) {
	const std::string_view shardIds = ctx.request->params.Get("with_shard_ids"sv);
	const std::string_view withVectors = ctx.request->params.Get("with_vectors"sv, "off"sv);

	auto db = dbAccess_.GetDBForQuery<kRoleDataRead>(ctx);

	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);

	const std::string_view limitParam = ctx.request->params.Get("limit"sv);
	const std::string_view offsetParam = ctx.request->params.Get("offset"sv);
	const std::string_view sortField = ctx.request->params.Get("sort_field"sv);
	const std::string_view sortOrder = ctx.request->params.Get("sort_order"sv);

	const std::string filterParam = reindexer::urldecode2(ctx.request->params.Get("filter"sv));
	const std::string fields = reindexer::urldecode2(ctx.request->params.Get("fields"sv));

	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	reindexer::WrSerializer querySer;
	querySer << "SELECT " << (fields.empty() ? reindexer::FieldsNamesFilter::kAllRegularFieldsName : fields);
	if (IsParameterSetOn(withVectors)) {
		querySer << ", " << reindexer::FieldsNamesFilter::kAllVectorFieldsName;
	}
	querySer << " FROM " << nsName;
	if (!filterParam.empty()) {
		querySer << " WHERE " << filterParam;
	}
	if (!sortField.empty()) {
		querySer << " ORDER BY " << sortField;

		if (sortOrder == "desc"sv) {
			querySer << " DESC";
		} else if (!sortOrder.empty() && (sortOrder != "asc")) {
			return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Invalid `sort_order` parameter"));
		}
	}
	if (!limitParam.empty()) {
		querySer << " LIMIT " << PrepareLimit(limitParam);
	}
	if (!offsetParam.empty()) {
		querySer << " OFFSET " << PrepareOffset(offsetParam);
	}

	auto query = reindexer::Query::FromSQL(querySer.Slice());
	if (ctx.request->params.Get("format"sv) != kCSVFileFmt) {
		query.ReqTotal();
	}

	int flags = kResultsCJson | kResultsWithPayloadTypes;
	if (IsParameterSetOn(shardIds)) {
		flags |= kResultsNeedOutputShardId | kResultsWithShardId;
	}

	reindexer::QueryResults res(flags);
	const auto ret = db.Select(query, res);
	if (!ret.ok()) {
		return response_.Status(ctx, http::HttpStatus(ret));
	}
	return results_.WriteItems(ctx, res);
}

int Items::putItems(http::Context& ctx) { return modifyItems(ctx, ModeUpdate); }
int Items::postItems(http::Context& ctx) { return modifyItems(ctx, ModeInsert); }
int Items::patchItems(http::Context& ctx) { return modifyItems(ctx, ModeUpsert); }
int Items::deleteItems(http::Context& ctx) { return modifyItems(ctx, ModeDelete); }

int Items::modifyItems(http::Context& ctx, ItemModifyMode mode) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	auto precepts = GetPrecepts(ctx);

	switch (response_.GetDataFormat(ctx)) {
		case DataFormat::JSON:
			return modifyItemsJSON(ctx, nsName, std::move(precepts), mode);
		case DataFormat::MsgPack:
			return modifyItemsMsgPack(ctx, nsName, std::move(precepts), mode);
		case DataFormat::Protobuf:
			return modifyItemsProtobuf(ctx, nsName, std::move(precepts), mode);
		case DataFormat::CSVFile:
		default:
			response_.ThrowUnsupportedOpFormat(ctx);
	}
}

int Items::modifyItemsJSON(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode) {
	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);
	std::string itemJson = ctx.body->Read();
	int cnt = 0;
	std::vector<std::string> updatedItems;

	if (itemJson.size()) {
		char* jsonPtr = &itemJson[0];
		std::size_t jsonLeft = itemJson.size();
		while (jsonPtr && *jsonPtr) {
			reindexer::Item item = db.NewItem(nsName);
			if (!item.Status().ok()) {
				return response_.JsonStatus(ctx, http::HttpStatus(item.Status()));
			}
			const char* prevPtr = jsonPtr;
			const auto str = std::string_view(jsonPtr, jsonLeft);
			if (jsonPtr != &itemJson[0] && reindexer::isBlank(str)) {
				break;
			}
			auto err = item.Unsafe().FromJSON(str, &jsonPtr, false);
			jsonLeft -= (jsonPtr - prevPtr);
			if (!err.ok()) {
				return response_.JsonStatus(ctx, http::HttpStatus(err));
			}

			item.SetPrecepts(precepts);
			err = modifyItem(db, nsName, item, mode);
			if (!err.ok()) {
				return response_.JsonStatus(ctx, http::HttpStatus(err));
			}

			if (item.GetID().IsValid()) {
				++cnt;
				if (!precepts.empty()) {
					updatedItems.emplace_back(item.GetJSON());
				}
			}
		}
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::JsonBuilder builder(ser);
	builder.Put(reindexer::kParamUpdated, cnt);
	builder.Put(reindexer::kParamSuccess, true);
	if (!precepts.empty()) {
		auto itemsArray = builder.Array(reindexer::kParamItems);
		for (const std::string& item : updatedItems) {
			itemsArray.Raw(item);
		}
		itemsArray.End();
	}
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Items::modifyItemsMsgPack(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode) {
	reindexer::QueryResults qr;
	int totalItems = 0;

	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);
	const std::string sbuffer = ctx.body->Read();

	std::size_t length = sbuffer.size();
	std::size_t offset = 0;

	while (offset < length) {
		reindexer::Item item = db.NewItem(nsName);
		if (!item.Status().ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(item.Status()));
		}

		auto err = item.FromMsgPack(std::string_view(sbuffer.data(), sbuffer.size()), offset);
		if (!err.ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(err));
		}

		item.SetPrecepts(precepts);
		err = precepts.empty() ? modifyItem(db, nsName, item, mode) : modifyItem(db, nsName, item, qr, mode);
		if (!err.ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(err));
		}

		if (item.GetID().IsValid()) {
			++totalItems;
		}
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::MsgPackBuilder msgpackBuilder(ser, reindexer::ObjType::TypeObject, precepts.empty() ? 2 : 3);
	msgpackBuilder.Put(reindexer::kParamUpdated, totalItems);
	msgpackBuilder.Put(reindexer::kParamSuccess, true);
	if (!precepts.empty()) {
		auto itemsArray = msgpackBuilder.Array(reindexer::kParamItems, qr.Count());
		for (auto& it : qr) {
			const auto err = it.GetMsgPack(ser, false);
			if (!err.ok()) {
				return response_.MsgpackStatus(ctx, http::HttpStatus(err));
			}
		}
		itemsArray.End();
	}

	return ctx.MSGPACK(http::StatusOK, ser.DetachChunk());
}

int Items::modifyItemsProtobuf(http::Context& ctx, std::string_view nsName, std::vector<std::string>&& precepts, ItemModifyMode mode) {
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::ProtobufBuilder builder(ser);

	auto sendError = [&](const reindexer::Error& err) {
		builder.Put(reindexer::kProtoErrorResultsFields.at(reindexer::kParamDescription), err.whatStr());
		builder.Put(reindexer::kProtoErrorResultsFields.at(reindexer::kParamResponseCode), err.code());
		return ctx.Protobuf(http::HttpStatus::errCodeToHttpStatus(err.code()), ser.DetachChunk());
	};

	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);
	reindexer::Item item = db.NewItem(nsName);
	if (const auto err = item.Status(); !err.ok()) {
		return sendError(err);
	}

	const std::string sbuffer = ctx.body->Read();
	if (const auto err = item.FromProtobuf(sbuffer); !err.ok()) {
		return sendError(err);
	}

	const bool hasPrecepts = !precepts.empty();
	item.SetPrecepts(std::move(precepts));
	if (const auto err = modifyItem(db, nsName, item, mode); !err.ok()) {
		return sendError(err);
	}

	const bool updated = item.GetID().IsValid();
	if (updated && hasPrecepts) {
		auto object = builder.Object(reindexer::kProtoModifyResultsFields.at(reindexer::kParamItems));
		const auto err = item.GetProtobuf(ser);
		object.End();
		if (!err.ok()) {
			// Discard the partially encoded item before writing the error message.
			ser.Reset();
			return sendError(err);
		}
	}

	builder.Put(reindexer::kProtoModifyResultsFields.at(reindexer::kParamUpdated), int(updated));
	builder.Put(reindexer::kProtoModifyResultsFields.at(reindexer::kParamSuccess), true);
	return ctx.Protobuf(http::StatusOK, ser.DetachChunk());
}

reindexer::Error Items::modifyItem(reindexer::Reindexer& db, std::string_view nsName, reindexer::Item& item, ItemModifyMode mode) noexcept {
	switch (mode) {
		case ModeUpsert:
			return db.Upsert(nsName, item);
		case ModeDelete:
			return db.Delete(nsName, item);
		case ModeInsert:
			return db.Insert(nsName, item);
		case ModeUpdate:
			return db.Update(nsName, item);
	}
	return {};
}

reindexer::Error Items::modifyItem(reindexer::Reindexer& db, std::string_view nsName, reindexer::Item& item, reindexer::QueryResults& qr,
								   ItemModifyMode mode) noexcept {
	switch (mode) {
		case ModeUpsert:
			return db.Upsert(nsName, item, qr);
		case ModeDelete:
			return db.Delete(nsName, item, qr);
		case ModeInsert:
			return db.Insert(nsName, item, qr);
		case ModeUpdate:
			return db.Update(nsName, item, qr);
	}
	return {};
}

}  // namespace

ApiPtr MakeItemsApi(DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results) {
	return std::make_unique<Items>(dbAccess, response, results);
}

}  // namespace reindexer_server::http_api
