#include "responsewriter.h"

#include <string_view>
#include <utility>
#include "core/type_consts.h"
#include "estl/chunk.h"
#include "net/http/router.h"
#include "server/config.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {

ResponseWriter::ResponseWriter(const ServerConfig& config) noexcept : config_(config) {}

DataFormat ResponseWriter::GetDataFormat(const http::Context& ctx) const { return dataFormatFromStr(ctx.request->params.Get("format")); }

void ResponseWriter::ThrowUnsupportedOpFormat(const http::Context& ctx) const {
	throw reindexer::Error(errParams, "Unsupported format '{}' for '{}'", ctx.request->params.Get("format"), ctx.request->path);
}

reindexer::WrSerializer ResponseWriter::MakeRestrictedWrSerializer(http::Context& ctx) const noexcept {
	return reindexer::WrSerializer(ctx.writer->GetChunk(), reindexer::WrSerializer::GrowthPolicy(config_.MaxHttpRspSize));
}

int ResponseWriter::StatusOK(http::Context& ctx, reindexer::chunk&& chunk) const {
	switch (GetDataFormat(ctx)) {
		case DataFormat::JSON:
			return ctx.JSON(http::StatusOK, std::move(chunk));
		case DataFormat::MsgPack:
			return ctx.MSGPACK(http::StatusOK, std::move(chunk));
		case DataFormat::Protobuf:
			return ctx.Protobuf(http::StatusOK, std::move(chunk));
		case DataFormat::CSVFile:
		default:
			throw reindexer::Error(errLogic, "'HTTPServer::statusOK' is not implemented for '{}' format",
								   ctx.request->params.Get("format"));
	}
}

DataFormat ResponseWriter::dataFormatFromStr(std::string_view str) {
	if (str.empty() || reindexer::iequals(str, kJSONFmt)) {
		return DataFormat::JSON;
	}
	if (reindexer::iequals(str, kMsgPackFmt)) {
		return DataFormat::MsgPack;
	}
	if (reindexer::iequals(str, kProtobufFmt)) {
		return DataFormat::Protobuf;
	}
	if (reindexer::iequals(str, kCSVFileFmt)) {
		return DataFormat::CSVFile;
	}
	throw reindexer::Error(errParams, "Unexpected format names:'{}'", str);
}

}  // namespace reindexer_server::http_api
