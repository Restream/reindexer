#pragma once

#include <cstddef>
#include <string_view>
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/enums.h"
#include "core/type_consts.h"
#include "estl/chunk.h"
#include "net/http/router.h"
#include "server/outputparameters.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_server {

struct ServerConfig;

namespace http_api {

namespace http = reindexer::net::http;

enum class [[nodiscard]] DataFormat { JSON, MsgPack, Protobuf, CSVFile };

class [[nodiscard]] ResponseWriter final {
	struct [[nodiscard]] DefaultAdditionalStatus {
		void operator()(const auto&) const noexcept {}
		std::size_t FieldsCount() const noexcept { return 0; }
	};

public:
	explicit ResponseWriter(const ServerConfig&) noexcept;

	DataFormat GetDataFormat(const http::Context&) const;
	[[noreturn]] void ThrowUnsupportedOpFormat(const http::Context&) const;
	reindexer::WrSerializer MakeRestrictedWrSerializer(http::Context&) const noexcept;
	int StatusOK(http::Context&, reindexer::chunk&&) const;

	template <typename Fn = DefaultAdditionalStatus>
	int Status(http::Context&, const http::HttpStatus& = {}, const Fn& = {}) const;
	template <typename Fn = DefaultAdditionalStatus>
	int JsonStatus(http::Context&, const http::HttpStatus& = {}, const Fn& = {}) const;
	template <typename Fn = DefaultAdditionalStatus>
	int MsgpackStatus(http::Context&, const http::HttpStatus& = {}, const Fn& = {}) const;
	template <typename Fn = DefaultAdditionalStatus>
	int ProtobufStatus(http::Context&, const http::HttpStatus& = {}, const Fn& = {}) const;

private:
	static DataFormat dataFormatFromStr(std::string_view);

	const ServerConfig& config_;
};

template <typename Fn>
int ResponseWriter::Status(http::Context& ctx, const http::HttpStatus& status, const Fn& additional) const {
	switch (GetDataFormat(ctx)) {
		case DataFormat::JSON:
			return JsonStatus(ctx, status, additional);
		case DataFormat::MsgPack:
			return MsgpackStatus(ctx, status, additional);
		case DataFormat::Protobuf:
			return ProtobufStatus(ctx, status, additional);
		case DataFormat::CSVFile:
		default:
			throw reindexer::Error(errLogic, "'HTTPServer::status' is not implemented for '{}' format", ctx.request->params.Get("format"));
	}
}

template <typename Fn>
int ResponseWriter::JsonStatus(http::Context& ctx, const http::HttpStatus& status, const Fn& additional) const {
	auto ser = MakeRestrictedWrSerializer(ctx);
	reindexer::JsonBuilder builder(ser);
	builder.Put(reindexer::kParamSuccess, status.code() == http::StatusOK);
	builder.Put(reindexer::kParamResponseCode, int(status.code()));
	builder.Put(reindexer::kParamDescription, status.whatStr());
	additional(builder);
	builder.End();
	return ctx.JSON(status.code(), ser.DetachChunk());
}

template <typename Fn>
int ResponseWriter::MsgpackStatus(http::Context& ctx, const http::HttpStatus& status, const Fn& additional) const {
	auto ser = MakeRestrictedWrSerializer(ctx);
	reindexer::MsgPackBuilder builder(ser, reindexer::ObjType::TypeObject, 3 + additional.FieldsCount());
	builder.Put(reindexer::kParamSuccess, status.code() == http::StatusOK);
	builder.Put(reindexer::kParamResponseCode, status.code());
	builder.Put(reindexer::kParamDescription, status.whatStr());
	additional(builder);
	builder.End();
	return ctx.MSGPACK(status.code(), ser.DetachChunk());
}

template <typename Fn>
int ResponseWriter::ProtobufStatus(http::Context& ctx, const http::HttpStatus& status, const Fn& additional) const {
	auto ser = MakeRestrictedWrSerializer(ctx);
	reindexer::ProtobufBuilder builder(ser);
	builder.Put(reindexer::kProtoErrorResultsFields.at(reindexer::kParamSuccess), status.code() == http::StatusOK);
	builder.Put(reindexer::kProtoErrorResultsFields.at(reindexer::kParamResponseCode), int(status.code()));
	builder.Put(reindexer::kProtoErrorResultsFields.at(reindexer::kParamDescription), status.whatStr());
	additional(builder);
	builder.End();
	return ctx.Protobuf(status.code(), ser.DetachChunk());
}

}  // namespace http_api
}  // namespace reindexer_server
