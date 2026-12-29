#include "queryresultswriter.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "core/cjson/csvbuilder.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/cjson/tagsmatcher.h"
#include "core/enums.h"
#include "core/item.h"
#include "core/nsselecter/joins/results.h"
#include "core/queryresults/aggregationresult.h"
#include "core/queryresults/localqueryresults.h"
#include "core/queryresults/queryresults.h"
#include "core/queryresults/tableviewbuilder.h"
#include "core/reindexer.h"
#include "core/schema.h"
#include "core/tag_name_index.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "estl/h_vector.h"
#include "itoa/itoa.h"
#include "net/http/router.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "server/outputparameters.h"
#include "tools/errors.h"
#include "tools/flagguard.h"
#include "tools/lsn.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"
#include "wal/walrecord.h"

namespace reindexer_server::http_api {

using namespace std::string_view_literals;

namespace {
std::optional<std::size_t> getQueryTotalCount(reindexer::QueryResults& res) {
	for (const auto& agg : res.GetAggregationResults()) {
		const auto type = agg.GetType();
		if (type == AggType::AggCount || type == AggType::AggCountCached) {
			return res.TotalCount();
		}
	}
	return std::nullopt;
}
}  // namespace

struct [[nodiscard]] QueryResultsWriter::SerializationOptions {
	std::optional<std::size_t> totalCount = std::nullopt;
	std::optional<std::size_t> queryTotalCount = std::nullopt;
	unsigned limit = kDefaultLimit;
	unsigned offset = kDefaultOffset;
};

QueryResultsWriter::QueryResultsWriter(DBAccess& dbAccess, ResponseWriter& response) noexcept : dbAccess_(dbAccess), response_(response) {}

int QueryResultsWriter::WriteRegular(http::Context& ctx, reindexer::QueryResults& res) {
	const auto total = getQueryTotalCount(res);
	return queryResults(ctx, res, {.totalCount = total, .queryTotalCount = total});
}

int QueryResultsWriter::WriteWithLimitOffset(http::Context& ctx, reindexer::QueryResults& res, unsigned limit, unsigned offset) {
	return queryResults(ctx, res,
						{.totalCount = res.Count(), .queryTotalCount = getQueryTotalCount(res), .limit = limit, .offset = offset});
}

int QueryResultsWriter::WriteItems(http::Context& ctx, reindexer::QueryResults& res) {
	return queryResults(ctx, res, {.totalCount = res.TotalCount()});
}

int QueryResultsWriter::WriteCommit(http::Context& ctx, reindexer::QueryResults& res) {
	return queryResults(ctx, res, {.totalCount = res.Count()});
}

int QueryResultsWriter::queryResultsJSON(http::Context& ctx, reindexer::QueryResults& res, const SerializationOptions& options,
										 bool withColumns, int width) {
	const auto offset = options.offset;
	const auto limit = options.limit;

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::JsonBuilder builder(ser);

	auto iarray = builder.Array(reindexer::kParamItems);
	auto it = offset < res.Count() ? (res.begin() + offset) : res.end();
	std::vector<std::string> jsonData;
	if (withColumns) {
		std::size_t size = res.Count();
		if (limit > offset && limit - offset < size) {
			size = limit - offset;
		}
		jsonData.reserve(size);
	}
	reindexer::WrSerializer itemSer;
	std::optional<reindexer::Reindexer> db;
	auto cjsonViewer = [this, &res, &ctx, &db](std::string_view cjson) {
		if (!db.has_value()) {
			db.emplace(dbAccess_.GetDB<kRoleDataRead>(ctx));
		}
		auto item = db->NewItem(res.GetNamespaces()[0]);
		const auto err = item.FromCJSON(cjson);
		if (!err.ok()) {
			throw reindexer::Error(err.code(), "Unable to parse CJSON for WAL item: {}", err.whatStr());
		}
		return std::string(item.GetJSON());
	};
	const bool isWALQuery = res.IsWALQuery();
	for (std::size_t i = 0; it != res.end() && i < limit; ++i, ++it) {
		if (!isWALQuery) {
			iarray.Raw("");
			if (withColumns) {
				itemSer.Reset();
				const auto err = it.GetJSON(itemSer, false);
				if (!err.ok()) {
					return response_.JsonStatus(ctx, http::HttpStatus(err));
				}
				jsonData.emplace_back(itemSer.Slice());
				ser.Write(itemSer.Slice());
			} else {
				const auto err = it.GetJSON(ser, false);
				if (!err.ok()) {
					return response_.JsonStatus(ctx, http::HttpStatus(err));
				}
			}
		} else {
			auto obj = iarray.Object();
			{
				auto lsnObj = obj.Object(reindexer::kWALParamLsn);
				it.GetLSN().GetJSON(lsnObj);
			}
			if (!it.IsRaw()) {
				iarray.Raw(reindexer::kWALParamItem, "");
				if (withColumns) {
					itemSer.Reset();
					const auto err = it.GetJSON(itemSer, false);
					if (!err.ok()) {
						return response_.JsonStatus(ctx, http::HttpStatus(err));
					}
					jsonData.emplace_back(itemSer.Slice());
					ser.Write(itemSer.Slice());
				} else {
					const auto err = it.GetJSON(ser, false);
					if (!err.ok()) {
						return response_.JsonStatus(ctx, http::HttpStatus(err));
					}
				}
			} else {
				reindexer::WALRecord rec(it.GetRaw());
				// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
				rec.GetJSON(obj, cjsonViewer);
			}
		}

		if (i == offset) {
			ser.Reserve(ser.Len() * (std::min(limit, unsigned(res.Count() - offset)) + 1));
		}
	}
	iarray.End();

	auto& aggs = res.GetAggregationResults();
	if (!aggs.empty()) {
		auto arrNode = builder.Array(reindexer::kParamAggregations);
		for (auto& agg : aggs) {
			arrNode.Raw("");
			agg.GetJSON(ser);
		}
	}

	queryResultParams(builder, res, std::move(jsonData), options, withColumns, width);
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int QueryResultsWriter::queryResultsCSV(http::Context& ctx, reindexer::QueryResults& res, const SerializationOptions& options) {
	if (res.IsWALQuery()) [[unlikely]] {
		throw reindexer::Error(errForbidden, "WAL queries (#lsn) are not supported in CSV");
	}
	if (!res.GetAggregationResults().empty()) {
		throw reindexer::Error(errForbidden, "Aggregations are not supported in CSV");
	}
	if (!res.GetExplainResults().empty()) {
		throw reindexer::Error(errForbidden, "Explain is not supported in CSV");
	}

	const std::size_t kChunkMaxSize = 0x1000;
	auto createChunk = [](const reindexer::WrSerializer& from, reindexer::WrSerializer& to) {
		char szBuf[64];
		std::size_t l = u32toax(from.Len(), szBuf) - szBuf;
		to << std::string_view(szBuf, l);
		to << "\r\n";
		to << from.Slice();
		to << "\r\n";
	};

	auto createCSVHeaders = [&res](reindexer::WrSerializer& ser, const reindexer::CsvOrdering& ordering) {
		const auto& tm = res.GetTagsMatcher(0);
		for (auto it = ordering.begin(); it != ordering.end(); ++it) {
			if (it != ordering.begin()) {
				ser << ',';
			}
			ser << tm.tag2name(*it);
		}
		if (res.ToLocalQr().Joined().empty()) {
			ser << "\n";
		} else {
			ser << ",joined_namespaces\n";
		}
	};

	auto wrSerRes = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::WrSerializer wrSerChunk;
	const auto schema = res.GetSchema(0);
	const bool withSchema = schema && !schema->IsEmpty();
	if (!res.IsLocal() && !withSchema) {
		throw reindexer::Error(errLogic, "Uploads in csv format without a namespace scheme are allowed only for local queries");
	}

	const auto limit = options.limit;
	const auto offset = options.offset;
	auto ordering = withSchema ? reindexer::CsvOrdering{schema->MakeCsvTagOrdering(res.GetTagsMatcher(0))}
							   : res.ToLocalQr().MakeCSVTagOrdering(limit, offset);

	createCSVHeaders(wrSerChunk, ordering);
	auto it = res.begin() + offset;
	for (std::size_t i = 0; it != res.end() && i < limit; ++i, ++it) {
		auto err = it.GetCSV(wrSerChunk, ordering);
		if (!err.ok()) {
			throw reindexer::Error(err.code(), "Unable to get {} item as CSV: {}", i, err.whatStr());
		}

		wrSerChunk << '\n';

		if (wrSerChunk.Len() > kChunkMaxSize) {
			createChunk(wrSerChunk, wrSerRes);
			wrSerChunk.Reset();
		}
	}

	if (wrSerChunk.Len()) {
		createChunk(wrSerChunk, wrSerRes);
	}

	return ctx.CSV(http::StatusOK, wrSerRes.DetachChunk());
}

int QueryResultsWriter::queryResultsMsgPack(http::Context& ctx, reindexer::QueryResults& res, const SerializationOptions& options,
											bool withColumns, int width) {
	if (res.IsWALQuery()) [[unlikely]] {
		throw reindexer::Error(errForbidden, "WAL queries (#lsn) are not supported in msgpack");
	}
	int paramsToSend = 3;
	if (!res.GetAggregationResults().empty()) {
		++paramsToSend;
	}
	if (!res.GetExplainResults().empty()) {
		++paramsToSend;
	}
	if (withColumns) {
		++paramsToSend;
	}
	if (options.totalCount.has_value()) {
		++paramsToSend;
	}
	if (options.queryTotalCount.has_value()) {
		++paramsToSend;
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::MsgPackBuilder msgpackBuilder(ser, reindexer::ObjType::TypeObject, paramsToSend);

	const auto offset = options.offset;
	const auto limit = options.limit;
	reindexer::WrSerializer itemSer;
	std::vector<std::string> jsonData;
	if (withColumns) {
		std::size_t size = res.Count();
		if (limit > offset && limit - offset < size) {
			size = limit - offset;
		}
		jsonData.reserve(size);
	}
	auto itemsArray = msgpackBuilder.Array(reindexer::kParamItems, std::min(std::size_t(limit), std::size_t(res.Count() - offset)));
	auto it = res.begin() + offset;
	for (std::size_t i = 0; it != res.end() && i < limit; ++i, ++it) {
		auto err = it.GetMsgPack(ser, false);
		if (!err.ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(err));
		}
		if (withColumns) {
			itemSer.Reset();
			err = it.GetJSON(itemSer, false);
			if (!err.ok()) {
				return response_.MsgpackStatus(ctx, http::HttpStatus(err));
			}
			jsonData.emplace_back(itemSer.Slice());
		}
	}
	itemsArray.End();

	if (!res.GetAggregationResults().empty()) {
		auto& aggs = res.GetAggregationResults();
		auto aggregationsArray = msgpackBuilder.Array(reindexer::kParamAggregations, aggs.size());
		for (auto& agg : aggs) {
			agg.GetMsgPack(ser);
		}
	}

	queryResultParams(msgpackBuilder, res, std::move(jsonData), options, withColumns, width);
	msgpackBuilder.End();

	return ctx.MSGPACK(http::StatusOK, ser.DetachChunk());
}

int QueryResultsWriter::queryResultsProtobuf(http::Context& ctx, reindexer::QueryResults& res, const SerializationOptions& options,
											 bool withColumns, int width) {
	if (res.IsWALQuery()) [[unlikely]] {
		throw reindexer::Error(errForbidden, "WAL queries (#lsn) are not supported in protobuf");
	}
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::ProtobufBuilder protobufBuilder(ser);

	const auto offset = options.offset;
	const auto limit = options.limit;
	auto& lres = res.ToLocalQr();
	reindexer::WrSerializer itemSer;
	std::vector<std::string> jsonData;
	if (withColumns) {
		std::size_t size = res.Count();
		if (limit > offset && limit - offset < size) {
			size = limit - offset;
		}
		jsonData.reserve(size);
	}
	for (std::size_t i = offset; i < lres.Count() && i < offset + limit; i++) {
		auto it = lres[i];
		auto err = it.GetProtobuf(ser);
		if (!err.ok()) {
			return response_.ProtobufStatus(ctx, http::HttpStatus(err));
		}
		if (withColumns) {
			itemSer.Reset();
			err = it.GetJSON(itemSer, false);
			if (!err.ok()) {
				return response_.ProtobufStatus(ctx, http::HttpStatus(err));
			}
			jsonData.emplace_back(itemSer.Slice());
		}
	}

	const reindexer::TagName aggregationField = reindexer::kProtoQueryResultsFields.at(reindexer::kParamAggregations);
	for (auto& agg : res.GetAggregationResults()) {
		auto aggregation = protobufBuilder.Object(aggregationField);
		agg.GetProtobuf(ser);
		aggregation.End();
	}

	const reindexer::TagName nsField = reindexer::kProtoQueryResultsFields.at(reindexer::kParamNamespaces);
	reindexer::h_vector<std::string_view, 1> namespaces(res.GetNamespaces());
	for (auto ns : namespaces) {
		protobufBuilder.Put(nsField, ns);
	}

	protobufBuilder.Put(reindexer::kProtoQueryResultsFields.at(reindexer::kParamCacheEnabled), res.IsCacheEnabled() && !res.IsWALQuery());

	if (!res.GetExplainResults().empty()) {
		protobufBuilder.Put(reindexer::kProtoQueryResultsFields.at(reindexer::kParamExplain), res.GetExplainResults());
	}

	if (options.totalCount.has_value()) {
		protobufBuilder.Put(reindexer::kProtoQueryResultsFields.at(reindexer::kParamTotalItems), std::int64_t(*options.totalCount));
	}
	if (options.queryTotalCount.has_value()) {
		protobufBuilder.Put(reindexer::kProtoQueryResultsFields.at(reindexer::kParamQueryTotalItems),
							std::int64_t(*options.queryTotalCount));
	}

	if (withColumns) {
		reindexer::table_view::TableCalculator tableCalculator(std::move(jsonData), width, reindexer::table_view::kNoOpts);
		const auto& header = tableCalculator.GetHeader();
		auto& columnsSettings = tableCalculator.GetColumnsSettings();
		for (const auto& part : header) {
			auto& data = columnsSettings[part];
			auto parametersObj = protobufBuilder.Object(reindexer::kProtoQueryResultsFields.at(reindexer::kParamColumns));
			parametersObj.Put(reindexer::kProtoColumnsFields.at(reindexer::kParamName), part);
			parametersObj.Put(reindexer::kProtoColumnsFields.at(reindexer::kParamWidthPercents), data.widthTerminalPercentage);
			parametersObj.Put(reindexer::kProtoColumnsFields.at(reindexer::kParamMaxChars), data.maxWidthCh);
			parametersObj.Put(reindexer::kProtoColumnsFields.at(reindexer::kParamWidthChars), data.widthCh);
			parametersObj.End();
		}
	}

	protobufBuilder.End();
	return ctx.Protobuf(http::StatusOK, ser.DetachChunk());
}

template <typename Builder>
void QueryResultsWriter::queryResultParams(Builder& builder, reindexer::QueryResults& res, std::vector<std::string>&& jsonData,
										   const SerializationOptions& options, bool withColumns, int width) {
	reindexer::h_vector<std::string_view, 1> namespaces(res.GetNamespaces());
	auto namespacesArray = builder.Array(reindexer::kParamNamespaces, namespaces.size());
	for (auto ns : namespaces) {
		namespacesArray.Put(reindexer::TagName::Empty(), ns);
	}
	namespacesArray.End();

	builder.Put(reindexer::kParamCacheEnabled, res.IsCacheEnabled() && !res.IsWALQuery());

	if (!res.GetExplainResults().empty()) {
		builder.Json(reindexer::kParamExplain, res.GetExplainResults());
	}

	if (options.totalCount.has_value()) {
		builder.Put(reindexer::kParamTotalItems, std::int64_t(*options.totalCount));
	}
	if (options.queryTotalCount.has_value()) {
		builder.Put(reindexer::kParamQueryTotalItems, std::int64_t(*options.queryTotalCount));
	}

	if (withColumns) {
		reindexer::table_view::TableCalculator tableCalculator(std::move(jsonData), width, reindexer::table_view::kNoOpts);
		const auto& header = tableCalculator.GetHeader();
		auto& columnsSettings = tableCalculator.GetColumnsSettings();
		auto headerArray = builder.Array(reindexer::kParamColumns, header.size());
		for (const auto& part : header) {
			auto& data = columnsSettings[part];
			auto parametersObj = headerArray.Object(reindexer::TagName::Empty(), 4);
			parametersObj.Put(reindexer::kParamName, part);
			parametersObj.Put(reindexer::kParamWidthPercents, data.widthTerminalPercentage);
			parametersObj.Put(reindexer::kParamMaxChars, data.maxWidthCh);
			parametersObj.Put(reindexer::kParamWidthChars, data.widthCh);
		}
	}
}

int QueryResultsWriter::queryResults(http::Context& ctx, reindexer::QueryResults& res, const SerializationOptions& options) {
	const std::string_view widthParam = ctx.request->params.Get("width"sv);
	const int width = widthParam.empty() ? 0 : reindexer::stoi(widthParam);

	const std::string_view withColumnsParam = ctx.request->params.Get("with_columns"sv);
	const bool withColumns = IsParameterSetOn(withColumnsParam) && width > 0;

	switch (response_.GetDataFormat(ctx)) {
		case DataFormat::JSON:
			return queryResultsJSON(ctx, res, options, withColumns, width);
		case DataFormat::MsgPack:
			return queryResultsMsgPack(ctx, res, options, withColumns, width);
		case DataFormat::Protobuf:
			return queryResultsProtobuf(ctx, res, options, withColumns, width);
		case DataFormat::CSVFile: {
			reindexer::CounterGuardAIRL32 cg(currentCsvDownloads_);
			if (currentCsvDownloads_.load() > kMaxConcurrentCsvDownloads) {
				throw reindexer::Error(errForbidden, "Unable to start new CSV download. Limit of concurrent downloads is {}",
									   kMaxConcurrentCsvDownloads);
			}
			return queryResultsCSV(ctx, res, options);
		}
		default:
			response_.ThrowUnsupportedOpFormat(ctx);
	}
}

}  // namespace reindexer_server::http_api
