#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/type_consts.h"
#include "gason/gason.h"
#include "net/http/router.h"
#include "responsewriter.h"
#include "server/loggerregistry.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using namespace std::string_view_literals;

reindexer::Error parseLoggerSettings(http::Context& ctx, LoggerSettings& settings) noexcept;
void serializeLoggerSettings(const LoggerSettings& settings, reindexer::JsonBuilder& builder);

class [[nodiscard]] Logging final : public IHTTPApi {
public:
	Logging(ILoggerConfigurator& loggerConfigurator, ResponseWriter& response) noexcept
		: loggerConfigurator_(loggerConfigurator), response_(response) {}

	void Attach(http::Router& router) override {
		router.PUT<Logging, &Logging::putCoreLoggingConfig>("/api/v1/logging/core/config", this);
		router.GET<Logging, &Logging::getCoreLoggingConfig>("/api/v1/logging/core/config", this);
		router.PUT<Logging, &Logging::putRpcLoggingConfig>("/api/v1/logging/rpc/config", this);
		router.GET<Logging, &Logging::getRpcLoggingConfig>("/api/v1/logging/rpc/config", this);
		router.PUT<Logging, &Logging::putGrpcLoggingConfig>("/api/v1/logging/grpc/config", this);
		router.GET<Logging, &Logging::getGrpcLoggingConfig>("/api/v1/logging/grpc/config", this);
		router.PUT<Logging, &Logging::putHttpLoggingConfig>("/api/v1/logging/http/config", this);
		router.GET<Logging, &Logging::getHttpLoggingConfig>("/api/v1/logging/http/config", this);
		router.PUT<Logging, &Logging::putServerLoggingConfig>("/api/v1/logging/server/config", this);
		router.GET<Logging, &Logging::getServerLoggingConfig>("/api/v1/logging/server/config", this);
	}

private:
	int putCoreLoggingConfig(http::Context& ctx);
	int getCoreLoggingConfig(http::Context& ctx);
	int putRpcLoggingConfig(http::Context& ctx);
	int getRpcLoggingConfig(http::Context& ctx);
	int putGrpcLoggingConfig(http::Context& ctx);
	int getGrpcLoggingConfig(http::Context& ctx);
	int putHttpLoggingConfig(http::Context& ctx);
	int getHttpLoggingConfig(http::Context& ctx);
	int putServerLoggingConfig(http::Context& ctx);
	int getServerLoggingConfig(http::Context& ctx);

	int putLoggingConfig(http::Context& ctx, LoggerComponent component);
	int getLoggingConfig(http::Context& ctx, LoggerComponent component);

	ILoggerConfigurator& loggerConfigurator_;
	ResponseWriter& response_;
};

int Logging::putCoreLoggingConfig(http::Context& ctx) { return putLoggingConfig(ctx, LoggerComponent::Core); }
int Logging::getCoreLoggingConfig(http::Context& ctx) { return getLoggingConfig(ctx, LoggerComponent::Core); }
int Logging::putRpcLoggingConfig(http::Context& ctx) { return putLoggingConfig(ctx, LoggerComponent::Rpc); }
int Logging::getRpcLoggingConfig(http::Context& ctx) { return getLoggingConfig(ctx, LoggerComponent::Rpc); }
int Logging::putGrpcLoggingConfig(http::Context& ctx) { return putLoggingConfig(ctx, LoggerComponent::Grpc); }
int Logging::getGrpcLoggingConfig(http::Context& ctx) { return getLoggingConfig(ctx, LoggerComponent::Grpc); }
int Logging::putHttpLoggingConfig(http::Context& ctx) { return putLoggingConfig(ctx, LoggerComponent::Http); }
int Logging::getHttpLoggingConfig(http::Context& ctx) { return getLoggingConfig(ctx, LoggerComponent::Http); }
int Logging::putServerLoggingConfig(http::Context& ctx) { return putLoggingConfig(ctx, LoggerComponent::Server); }
int Logging::getServerLoggingConfig(http::Context& ctx) { return getLoggingConfig(ctx, LoggerComponent::Server); }

int Logging::putLoggingConfig(http::Context& ctx, LoggerComponent component) {
	LoggerSettings settings;
	if (auto err = parseLoggerSettings(ctx, settings); !err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	reindexer::Error err{loggerConfigurator_.ApplySettings(component, settings)};
	return response_.Status(ctx, http::HttpStatus(err));
}

int Logging::getLoggingConfig(http::Context& ctx, LoggerComponent component) {
	auto ser{response_.MakeRestrictedWrSerializer(ctx)};
	reindexer::JsonBuilder builder{ser};
	const auto settings{loggerConfigurator_.GetSettings(component)};
	serializeLoggerSettings(settings, builder);
	builder.End();
	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

reindexer::Error parseLoggerSettings(http::Context& ctx, LoggerSettings& settings) noexcept {
	try {
		gason::JsonParser parser;
		const auto body{ctx.body->Read()};
		const auto root{parser.Parse(body)};
		const auto level{root["level"sv]};
		if (level.isEmpty()) {
			return reindexer::Error(errParams, "Required parameter 'level' is not found");
		}
		const auto levelStr{level.As<std::string_view>()};
		const auto logLevel{reindexer::logLevelFromString(levelStr)};
		if (logLevel == LogNone && !reindexer::iequals(levelStr, "none"sv)) {
			return reindexer::Error(errParams,
									"'level' value is incorrect, the following values are expected: none, error, warning, info, trace");
		}
		settings.level = logLevel;
	} catch (const std::exception& ex) {
		return reindexer::Error(errParseJson, "Logger settings: {}", ex.what());
	}
	return {};
}

void serializeLoggerSettings(const LoggerSettings& settings, reindexer::JsonBuilder& builder) {
	builder.Put("level", reindexer::logLevelToString(settings.level));
	builder.Put("path", settings.path.value_or(std::string{}));
}

}  // namespace

ApiPtr MakeLoggingApi(ILoggerConfigurator& loggerConfigurator, ResponseWriter& response) {
	return std::make_unique<Logging>(loggerConfigurator, response);
}

}  // namespace reindexer_server::http_api
