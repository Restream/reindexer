#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "net/http/router.h"
#include "reindexer_version.h"
#include "responsewriter.h"
#include "server/config.h"
#include "server/loggerregistry.h"
#include "tools/clock.h"
#include "tools/stringstools.h"

#if REINDEX_WITH_JEMALLOC
#include <cstdint>
#include <tuple>
#include "tools/alloc_ext/je_malloc_extension.h"
#endif
#if REINDEX_WITH_GPERFTOOLS
#include <cstring>
#include <string_view>
#include "tools/alloc_ext/tc_malloc_extension.h"
#endif

namespace reindexer_server::http_api {
namespace {
using reindexer::system_clock_w;

class [[nodiscard]] Diagnostics final : public IHTTPApi {
public:
	Diagnostics(const ServerConfig& config, ILoggerConfigurator& loggerConfigurator, ResponseWriter& response,
				system_clock_w::time_point startTs) noexcept
		: config_(config), loggerConfigurator_(loggerConfigurator), response_(response), startTs_(startTs) {}

	void Attach(http::Router& router) override {
		router.GET<Diagnostics, &Diagnostics::check>("/api/v1/check", this);
		router.POST<Diagnostics, &Diagnostics::postMemReset>("/api/v1/allocator/drop_cache", this);
		router.GET<Diagnostics, &Diagnostics::getMemInfo>("/api/v1/allocator/info", this);
	}

private:
	int check(http::Context& ctx);
	int postMemReset(http::Context& ctx);
	int getMemInfo(http::Context& ctx);

	const ServerConfig& config_;
	ILoggerConfigurator& loggerConfigurator_;
	ResponseWriter& response_;
	const system_clock_w::time_point startTs_;
};

int Diagnostics::check(http::Context& ctx) {
	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		reindexer::JsonBuilder builder(ser);
		builder.Put("version", REINDEX_VERSION);

		const size_t startTs = std::chrono::duration_cast<std::chrono::seconds>(startTs_.time_since_epoch()).count();
		const size_t uptime = std::chrono::duration_cast<std::chrono::seconds>(system_clock_w::now() - startTs_).count();
		const auto coreLog{loggerConfigurator_.GetSettings(LoggerComponent::Core)};
		const auto serverLog{loggerConfigurator_.GetSettings(LoggerComponent::Server)};
		const auto rpcLog{loggerConfigurator_.GetSettings(LoggerComponent::Rpc)};
		const auto grpcLog{loggerConfigurator_.GetSettings(LoggerComponent::Grpc)};
		const auto httpLog{loggerConfigurator_.GetSettings(LoggerComponent::Http)};
		builder.Put("start_time", startTs);
		builder.Put("uptime", uptime);
		builder.Put("rpc_address", config_.RPCAddr);
		builder.Put("rpcs_address", config_.RPCsAddr);
		builder.Put("http_address", config_.HTTPAddr);
		builder.Put("https_address", config_.HTTPsAddr);
		builder.Put("urpc_address", config_.RPCUnixAddr);
		builder.Put("storage_path", config_.StoragePath);
		builder.Put("core_log", coreLog.path.value_or(config_.CoreLog));
		builder.Put("server_log", serverLog.path.value_or(config_.ServerLog));
		builder.Put("rpc_log", rpcLog.path.value_or(config_.RpcLog));
		builder.Put("grpc_log", grpcLog.path.value_or(config_.GrpcLog));
		builder.Put("http_log", httpLog.path.value_or(config_.HttpLog));
		builder.Put("log_level", config_.LogLevel);
		builder.Put("core_log_level", reindexer::logLevelToString(coreLog.level));
		builder.Put("server_log_level", reindexer::logLevelToString(serverLog.level));
		builder.Put("rpc_log_level", reindexer::logLevelToString(rpcLog.level));
		builder.Put("grpc_log_level", reindexer::logLevelToString(grpcLog.level));
		builder.Put("http_log_level", reindexer::logLevelToString(httpLog.level));
		{
			auto heapWatcher = builder.Object("heap_watcher");
			if (config_.AllocatorCacheLimit >= 0) {
				heapWatcher.Put("cache_limit_bytes", config_.AllocatorCacheLimit);
			} else {
				heapWatcher.Put("cache_limit_bytes", "disabled");
			}
			std::string allocatorCachePartStr;
			if (config_.AllocatorCachePart >= 0) {
				allocatorCachePartStr = std::to_string(int(config_.AllocatorCachePart * 100));
				allocatorCachePartStr += '%';
			} else {
				allocatorCachePartStr = "disabled";
			}
			heapWatcher.Put("cache_limit_part", allocatorCachePartStr);
		}

#if REINDEX_WITH_JEMALLOC
		if (reindexer::alloc_ext::JEMallocIsAvailable()) {
			size_t val = 0, val1 = 1, sz = sizeof(size_t);

			uint64_t epoch = 1;
			sz = sizeof(epoch);
			std::ignore = reindexer::alloc_ext::mallctl("epoch", &epoch, &sz, &epoch, sz);

			std::ignore = reindexer::alloc_ext::mallctl("stats.resident", &val, &sz, nullptr, 0);
			builder.Put("heap_size", val);

			std::ignore = reindexer::alloc_ext::mallctl("stats.allocated", &val, &sz, nullptr, 0);
			builder.Put("current_allocated_bytes", val);

			std::ignore = reindexer::alloc_ext::mallctl("stats.active", &val1, &sz, nullptr, 0);
			builder.Put("pageheap_free", val1 - val);

			std::ignore = reindexer::alloc_ext::mallctl("stats.retained", &val, &sz, nullptr, 0);
			builder.Put("pageheap_unmapped", val);
		}
#elif REINDEX_WITH_GPERFTOOLS
		if (reindexer::alloc_ext::TCMallocIsAvailable()) {
			size_t val = 0;
			reindexer::alloc_ext::instance()->GetNumericProperty("generic.current_allocated_bytes", &val);
			builder.Put("current_allocated_bytes", val);

			reindexer::alloc_ext::instance()->GetNumericProperty("generic.heap_size", &val);
			builder.Put("heap_size", val);

			reindexer::alloc_ext::instance()->GetNumericProperty("tcmalloc.pageheap_free_bytes", &val);
			builder.Put("pageheap_free", val);

			reindexer::alloc_ext::instance()->GetNumericProperty("tcmalloc.pageheap_unmapped_bytes", &val);
			builder.Put("pageheap_unmapped", val);
		}
#endif
	}

	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

int Diagnostics::postMemReset(http::Context& ctx) {
#if REINDEX_WITH_GPERFTOOLS
	if (reindexer::alloc_ext::TCMallocIsAvailable()) {
		reindexer::alloc_ext::instance()->ReleaseFreeMemory();
		return response_.Status(ctx);
	}
	return ctx.String(http::StatusForbidden,
					  "Reindexer was compiled with tcmalloc, but tcmalloc shared library is not linked. Try LD_PRELOAD to link it");
#else
	return ctx.String(http::StatusForbidden, "Reindexer was compiled without tcmalloc");
#endif
}

int Diagnostics::getMemInfo(http::Context& ctx) {
#if REINDEX_WITH_GPERFTOOLS
	if (reindexer::alloc_ext::TCMallocIsAvailable()) {
		const int bufSize = 32000;
		char buf[bufSize];
		reindexer::alloc_ext::instance()->GetStats(buf, bufSize);
		return ctx.String(http::StatusOK, std::string_view(buf, std::strlen(buf)));
	}
	return ctx.String(http::StatusForbidden,
					  "Reindexer was compiled with tcmalloc, but tcmalloc shared library is not linked. Try LD_PRELOAD to link it");
#else
	return ctx.String(http::StatusForbidden, "Reindexer was compiled without tcmalloc");
#endif
}

}  // namespace

ApiPtr MakeDiagnosticsApi(const ServerConfig& config, ILoggerConfigurator& loggerConfigurator, ResponseWriter& response,
						  reindexer::system_clock_w::time_point startTs) {
	return std::make_unique<Diagnostics>(config, loggerConfigurator, response, startTs);
}

}  // namespace reindexer_server::http_api
