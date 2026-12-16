#include "httpserver.h"

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include "config.h"
#include "http/apifactory.h"
#include "http/dbaccess.h"
#include "http/services.h"
#include "loggerwrapper.h"
#include "net/http/serverconnection.h"
#include "net/listener.h"
#include "net/stat.h"
#include "statscollect/istatswatcher.h"
#include "statscollect/prometheus.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"
#include "tools/tls.h"

namespace reindexer_server {
namespace net = reindexer::net;
namespace http = net::http;

HTTPServer::HTTPServer(DBManager& dbMgr, LoggerWrapper& logger, const ServerConfig& serverConfig, ILoggerConfigurator& loggerConfigurator,
					   Prometheus* prometheus, IStatsWatcher* statsWatcher)
	: services_(std::make_unique<http_api::HTTPServices>(dbMgr, logger, serverConfig, loggerConfigurator, statsWatcher)),
	  prometheus_(prometheus) {}

HTTPServer::~HTTPServer() = default;

void HTTPServer::Start(const std::string& addr, net::ev::dynamic_loop& loop) {
	if (!apis_.empty()) {
		throw reindexer::Error(errLogic, "HTTP server has already been started");
	}

	apis_ = http_api::MakeApis(*services_, loop);
	for (auto& api : apis_) {
		api->Attach(router_);
	}
	router_.OnResponse(this, &HTTPServer::onResponse);
	router_.Middleware<http_api::DBAccess, &http_api::DBAccess::CheckAuth>(&services_->db);
	router_.Logger<HTTPServer, &HTTPServer::logger>(this);

	if (prometheus_) {
		prometheus_->Attach(router_);
	}

	const auto& config = services_->config;
	auto sslCtx = config.HTTPsAddr == addr ? reindexer::openssl::create_server_context(config.SslCertPath, config.SslKeyPath) : nullptr;
	auto factory = http::ServerConnection::NewFactory(router_, config.MaxHttpReqSize);
	if (config.HttpThreadingMode == ServerConfig::kDedicatedThreading) {
		listener_ = std::make_unique<net::ForkedListener>(loop, std::move(factory), std::move(sslCtx));
	} else {
		listener_ = std::make_unique<net::Listener<net::ListenerType::Shared>>(loop, std::move(factory), std::move(sslCtx));
	}
	listener_->Bind(addr, net::socket_domain::tcp);
}

void HTTPServer::Stop() { listener_->Stop(); }

void HTTPServer::logger(http::Context& ctx) {
	const auto level{ctx.writer->RespCode() >= 400 ? spdlog::level::err : spdlog::level::info};
	auto& log = services_->logger;
	if (!log.should_log(level)) {
		return;
	}

	reindexer::WrSerializer ser;
	const auto statDiff = reindexer::HandlerStat() - ctx.stat.allocStat;
	const auto* clientData = static_cast<const http_api::HTTPClientData*>(ctx.clientData.get());
	ser << ctx.request->clientAddr << " - " << (clientData ? clientData->auth.Login() : "") << ' ' << ctx.request->method << ' '
		<< ctx.request->uri << ' ' << ctx.writer->RespCode() << ' ' << ctx.writer->Written() << ' ' << statDiff.GetTimeElapsed() << "us";
	if (services_->config.DebugAllocs) {
		ser << " | allocs: " << statDiff.GetAllocsCnt() << ", allocated: " << statDiff.GetAllocsBytes() << " byte(s)";
	}
	if (level == spdlog::level::err) {
		log.error(ser.Slice());
	} else {
		log.info(ser.Slice());
	}
}

void HTTPServer::onResponse(http::Context& ctx) {
	if (auto* stats = services_->statsWatcher) {
		static constexpr std::string_view kSource = "http";
		static const std::string kUnknownDBName = "<unknown>";
		std::string dbName;
		const std::string* dbNamePtr = &kUnknownDBName;
		if (ctx.request && !ctx.request->urlParams.empty() && ctx.request->path.starts_with("/api/v1/db/")) {
			dbName = reindexer::urldecode2(ctx.request->urlParams[0]);
			dbNamePtr = &dbName;
		}
		stats->OnInputTraffic(*dbNamePtr, kSource, {}, ctx.stat.sizeStat.reqSizeBytes);
		stats->OnOutputTraffic(*dbNamePtr, kSource, {}, ctx.stat.sizeStat.respSizeBytes);
	}
}

}  // namespace reindexer_server
