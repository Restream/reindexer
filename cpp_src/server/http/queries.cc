#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/enums.h"
#include "core/query/query.h"
#include "core/query/query_impl.h"
#include "core/query/sql/sql_helpers.h"
#include "core/query/sql/sql_suggestions.h"
#include "core/queryresults/queryresults.h"
#include "core/reindexer.h"
#include "core/tag_name_index.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "debug/crashqueryreporter.h"
#include "estl/tokenizer_range.h"
#include "ihttpapi.h"
#include "net/http/router.h"
#include "queryresultswriter.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "tools/assertrx.h"
#include "tools/errors.h"
#include "tools/logger.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {

using namespace std::string_view_literals;

class [[nodiscard]] Queries final : public IHTTPApi {
public:
	Queries(DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results) noexcept
		: dbAccess_(dbAccess), response_(response), results_(results) {}

	void Attach(http::Router& router) override {
		router.GET<Queries, &Queries::getSQLQuery>("/api/v1/db/:db/query", this);
		router.POST<Queries, &Queries::postQuery>("/api/v1/db/:db/query", this);
		router.POST<Queries, &Queries::postSQLQuery>("/api/v1/db/:db/sqlquery", this);
		router.POST<Queries, &Queries::updateQuery>("/api/v1/db/:db/dslquery", this);
		router.DELETE<Queries, &Queries::deleteQuery>("/api/v1/db/:db/query", this);
		router.PUT<Queries, &Queries::updateQuery>("/api/v1/db/:db/query", this);
		router.GET<Queries, &Queries::getSQLSuggest>("/api/v1/db/:db/suggest", this);
		router.POST<Queries, &Queries::queryConvertSql>("/api/v1/query/convert/sql", this);
		router.POST<Queries, &Queries::queryConvertDsl>("/api/v1/query/convert/dsl", this);
	}

private:
	enum class [[nodiscard]] QueryFormat { Sql, Dsl, PrettySql, Unknown };

	int getSQLQuery(http::Context& ctx);
	int postQuery(http::Context& ctx);
	int postSQLQuery(http::Context& ctx);
	int updateQuery(http::Context& ctx);
	int deleteQuery(http::Context& ctx);
	int getSQLSuggest(http::Context& ctx);
	int queryConvertSql(http::Context& ctx);
	int queryConvertDsl(http::Context& ctx);

	reindexer::Error execQueryByType(reindexer::ConstQueryImpl query, reindexer::QueryResults& res, http::Context& ctx);
	static QueryFormat parseFormat(std::string_view formatStr) noexcept;
	int queryConvert(http::Context& ctx, QueryFormat incomingFormat);

	DBAccess& dbAccess_;
	ResponseWriter& response_;
	QueryResultsWriter& results_;
};

class [[nodiscard]] PutLocation {
public:
	explicit PutLocation(reindexer::TokenizerRange range) noexcept : range_(range) {}
	void operator()(auto& builder) const {
		auto node = builder.Object("location"sv, 4);
		node.Put("line_start"sv, std::int64_t(range_.lineStart));
		node.Put("column_start"sv, std::int64_t(range_.columnStart));
		node.Put("line_end"sv, std::int64_t(range_.lineEnd));
		node.Put("column_end"sv, std::int64_t(range_.columnEnd));
	}
	std::size_t FieldsCount() const noexcept { return 1; }

private:
	const reindexer::TokenizerRange range_;
};

int Queries::getSQLQuery(http::Context& ctx) {
	const std::string sqlQuery = reindexer::urldecode2(ctx.request->params.Get("q"sv));
	if (sqlQuery.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `q` parameter"));
	}

	const std::string_view limitParam = ctx.request->params.Get("limit"sv);
	const std::string_view offsetParam = ctx.request->params.Get("offset"sv);

	const unsigned limit = PrepareLimit(limitParam);
	const unsigned offset = PrepareOffset(offsetParam);

	reindexer::QueryResults res;
	reindexer::ActiveQueryScope scope(sqlQuery);
	reindexer::Query query;
	try {
		query = reindexer::Query::FromSQL(sqlQuery);
	} catch (const reindexer::SqlParserError& err) {
		return response_.Status(ctx, http::HttpStatus(err.AsError()), PutLocation(err.Range()));
	}
	reindexer::ApplySqlModifyDefaults(query);
	const auto err = execQueryByType(reindexer::Impl(query), res, ctx);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}

	if (limit != kDefaultLimit || offset != kDefaultOffset) {
		return results_.WriteWithLimitOffset(ctx, res, limit, offset);
	}
	return results_.WriteRegular(ctx, res);
}

int Queries::postQuery(http::Context& ctx) {
	reindexer::Query q;
	try {
		q = reindexer::Query::FromJSON(ctx.body->Read());
	} catch (reindexer::Error& err) {
		return response_.Status(ctx, http::HttpStatus(err));
	}

	auto db = dbAccess_.GetDB<kRoleDataRead>(ctx);

	reindexer::QueryResults res;
	reindexer::ActiveQueryScope scope(reindexer::Impl(q), QuerySelect);
	const auto err = db.Select(q, res);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return results_.WriteRegular(ctx, res);
}

int Queries::postSQLQuery(http::Context& ctx) {
	const std::string sqlQuery = ctx.body->Read();
	if (sqlQuery.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Query is empty"));
	}
	reindexer::QueryResults res;
	reindexer::ActiveQueryScope scope(sqlQuery);
	reindexer::Query query;
	try {
		query = reindexer::Query::FromSQL(sqlQuery);
	} catch (const reindexer::SqlParserError& err) {
		return response_.Status(ctx, http::HttpStatus(err.AsError()), PutLocation(err.Range()));
	}
	reindexer::ApplySqlModifyDefaults(query);
	const auto err = execQueryByType(reindexer::Impl(query), res, ctx);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	return results_.WriteRegular(ctx, res);
}

int Queries::updateQuery(http::Context& ctx) {
	reindexer::Query q;
	try {
		q = reindexer::Query::FromJSON(ctx.body->Read());
	} catch (reindexer::Error& err) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}

	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);

	reindexer::QueryResults res;
	reindexer::ActiveQueryScope scope(reindexer::Impl(q), QueryUpdate);
	const auto err = db.Update(q, res);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::JsonBuilder builder(ser);
	builder.Put("updated", res.Count());
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Queries::deleteQuery(http::Context& ctx) {
	reindexer::Query q;
	try {
		q = reindexer::Query::FromJSON(ctx.body->Read());
	} catch (reindexer::Error& err) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}

	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx);

	reindexer::QueryResults res;
	reindexer::ActiveQueryScope scope(reindexer::Impl(q), QueryDelete);
	const auto err = db.Delete(q, res);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(err));
	}
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	reindexer::JsonBuilder builder(ser);
	builder.Put("updated", res.Count());
	builder.End();

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Queries::getSQLSuggest(http::Context& ctx) {
	const std::string sqlQuery = reindexer::urldecode2(ctx.request->params.Get("q"sv));
	if (sqlQuery.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `q` parameter"));
	}

	const std::string_view posParam = ctx.request->params.Get("pos"sv);
	if (posParam.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `pos` parameter"));
	}
	const std::string_view lineParam = ctx.request->params.Get("line"sv);
	if (lineParam.empty()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `line` parameter"));
	}
	const int pos = reindexer::stoi(posParam);
	if (pos < 0) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "`pos` parameter should be >= 0"));
	}
	const int line = reindexer::stoi(lineParam);
	if (line < 0) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, "`line` parameter should be >= 0"));
	}

	std::size_t bytePos = 0;
	auto err = reindexer::cursorPosToBytePos(sqlQuery, line, pos, bytePos);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, err.whatStr()));
	}

	logFmt(LogTrace, "GetSQLSuggest() incoming data: {}, {}", sqlQuery, bytePos);

	reindexer::SQLSuggestions suggestions;
	err = dbAccess_.GetDB<kRoleDataRead>(ctx).GetSqlSuggestions(sqlQuery, bytePos, suggestions);
	if (!err.ok()) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, err.whatStr()));
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		reindexer::JsonBuilder builder(ser);
		{
			auto node = builder.Array("suggests");
			for (auto& suggest : suggestions.suggestions) {
				node.Put(reindexer::TagName::Empty(), suggest);
			}
		}
		if (!suggestions.errorMessage.empty()) {
			builder.Put("error", suggestions.errorMessage);
		}
		if (suggestions.errorRange) {
			auto node = builder.Object("error_location");
			node.Put("line_start", suggestions.errorRange->lineStart);
			node.Put("column_start", suggestions.errorRange->columnStart);
			node.Put("line_end", suggestions.errorRange->lineEnd);
			node.Put("column_end", suggestions.errorRange->columnEnd);
		}
	}

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Queries::queryConvertSql(http::Context& ctx) { return queryConvert(ctx, QueryFormat::Sql); }

int Queries::queryConvertDsl(http::Context& ctx) { return queryConvert(ctx, QueryFormat::Dsl); }

reindexer::Error Queries::execQueryByType(reindexer::ConstQueryImpl query, reindexer::QueryResults& res, http::Context& ctx) {
	switch (query.Type()) {
		case QuerySelect:
			return dbAccess_.GetDBForQuery<kRoleDataRead>(ctx).Select(*query, res);
		case QueryDelete:
			return dbAccess_.GetDBForQuery<kRoleDataWrite>(ctx).Delete(*query, res);
		case QueryUpdate:
			return dbAccess_.GetDBForQuery<kRoleDataWrite>(ctx).Update(*query, res);
		case QueryTruncate:
			return dbAccess_.GetDBForQuery<kRoleDBAdmin>(ctx).TruncateNamespace(query.NsName());
	}
	throw reindexer::Error(errParams, "unknown query type {}", int(query.Type()));
}

Queries::QueryFormat Queries::parseFormat(std::string_view formatStr) noexcept {
	if (reindexer::iequals(formatStr, "sql")) {
		return QueryFormat::Sql;
	} else if (reindexer::iequals(formatStr, "dsl")) {
		return QueryFormat::Dsl;
	} else if (reindexer::iequals(formatStr, "pretty_sql")) {
		return QueryFormat::PrettySql;
	} else {
		return QueryFormat::Unknown;
	}
}

int Queries::queryConvert(http::Context& ctx, QueryFormat incomingFormat) {
	assertrx(incomingFormat == QueryFormat::Sql || incomingFormat == QueryFormat::Dsl);
	const std::string strQuery = ctx.body->Read();
	if (strQuery.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Query is empty"));
	}
	const std::string formatStr = reindexer::urldecode2(ctx.request->params.Get("to"sv));
	if (formatStr.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `to` parameter"));
	}
	const auto format = parseFormat(formatStr);
	try {
		const auto q = incomingFormat == QueryFormat::Sql ? reindexer::Query::FromSQL(strQuery) : reindexer::Query::FromJSON(strQuery);
		reindexer::ConstQueryImpl queryImpl = reindexer::Impl(q);
		reindexer::WrSerializer ser(ctx.writer->GetChunk());
		{
			reindexer::JsonBuilder builder(ser);
			switch (format) {
				case QueryFormat::Sql:
					builder.Put("format", "sql");
					builder.Put("query", queryImpl.GetSQL(queryImpl.Type()));
					break;
				case QueryFormat::Dsl:
					builder.Put("format", "dsl");
					builder.Raw("query", queryImpl.GetJSON());
					break;
				case QueryFormat::PrettySql:
					builder.Put("format", "pretty_sql");
					builder.Put("query", queryImpl.GetSQL(queryImpl.Type(), reindexer::Pretty_True));
					break;
				case QueryFormat::Unknown:
					return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Unknown format '" + formatStr + '\''));
			}
		}
		return ctx.JSON(http::StatusOK, ser.DetachChunk());
	} catch (const std::exception& err) {
		return response_.JsonStatus(ctx, http::HttpStatus(http::StatusBadRequest, err.what()));
	}
}

}  // namespace

ApiPtr MakeQueriesApi(DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results) {
	return std::make_unique<Queries>(dbAccess, response, results);
}

}  // namespace reindexer_server::http_api
