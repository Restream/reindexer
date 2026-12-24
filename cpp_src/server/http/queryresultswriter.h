#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

namespace reindexer {
class QueryResults;
namespace net::http {
struct Context;
}  // namespace net::http
}  // namespace reindexer

namespace reindexer_server::http_api {

namespace http = reindexer::net::http;

class DBAccess;
class ResponseWriter;

class [[nodiscard]] QueryResultsWriter final {
public:
	QueryResultsWriter(DBAccess&, ResponseWriter&) noexcept;

	int WriteRegular(http::Context&, reindexer::QueryResults&);
	int WriteWithLimitOffset(http::Context&, reindexer::QueryResults&, unsigned limit, unsigned offset);
	int WriteItems(http::Context&, reindexer::QueryResults&);
	int WriteCommit(http::Context&, reindexer::QueryResults&);

private:
	struct SerializationOptions;

	int queryResults(http::Context&, reindexer::QueryResults&, const SerializationOptions&);
	int queryResultsJSON(http::Context&, reindexer::QueryResults&, const SerializationOptions&, bool withColumns, int width);
	int queryResultsCSV(http::Context&, reindexer::QueryResults&, const SerializationOptions&);
	int queryResultsMsgPack(http::Context&, reindexer::QueryResults&, const SerializationOptions&, bool withColumns, int width);
	int queryResultsProtobuf(http::Context&, reindexer::QueryResults&, const SerializationOptions&, bool withColumns, int width);
	template <typename Builder>
	void queryResultParams(Builder&, reindexer::QueryResults&, std::vector<std::string>&& jsonData, const SerializationOptions&,
						   bool withColumns, int width);

	DBAccess& dbAccess_;
	ResponseWriter& response_;

	static constexpr std::int32_t kMaxConcurrentCsvDownloads = 2;
	std::atomic<std::int32_t> currentCsvDownloads_{0};
};

}  // namespace reindexer_server::http_api
