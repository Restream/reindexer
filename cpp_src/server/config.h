#pragma once

#include <chrono>
#include <string>
#include <vector>
#include "core/reindexerconfig.h"

namespace reindexer {
class Error;
}

namespace YAML {
class Node;
}

namespace reindexer_server {

enum class [[nodiscard]] ServerMode { Standalone, Builtin };

// NOLINTBEGIN(clang-analyzer-optin.performance.Padding)
struct [[nodiscard]] ServerConfig {
	// This timeout is required to avoid locks, when raft leader does not exist
	constexpr static auto kDefaultHttpWriteTimeout = std::chrono::seconds(60);

	ServerConfig(bool tcMallocIsAvailable)
#ifdef REINDEX_WITH_GPERFTOOLS
		: tcMallocIsAvailable_(tcMallocIsAvailable)
#endif
	{
		(void)tcMallocIsAvailable;
		Reset();
	}

	const std::vector<std::string>& Args() const { return args_; }
	void Reset();

	reindexer::Error ParseYaml(const std::string& yaml);
	reindexer::Error ParseFile(const std::string& configPath);
	reindexer::Error ParseCmd(int argc, char* argv[]);

	std::string WebRoot;
	std::string StorageEngine;
	std::string HTTPAddr;
	std::string RPCAddr;
	std::string HTTPsAddr;
	std::string RPCsAddr;
	std::string RPCUnixAddr;
	std::string RPCThreadingMode;
	std::string RPCUnixThreadingMode;
	std::string HttpThreadingMode;
	std::string LogLevel;
	std::string ServerLogLevel;
	std::string CoreLogLevel;
	std::string HttpLogLevel;
	std::string RpcLogLevel;
	std::string GrpcLogLevel;
	std::string ServerLog;
	std::string CoreLog;
	std::string HttpLog;
	std::string RpcLog;
	std::string GrpcLog;
	std::string StoragePath;
	std::string SslCertPath;
	std::string SslKeyPath;
	/// A database opens despite load errors of its namespaces, embedder models or model registry.
	bool StartWithErrors;
	bool AllowNamespaceLeak;
#ifndef _WIN32
	std::string UserName;
	std::string DaemonPidFile;
	bool Daemonize;
#else
	bool InstallSvc;
	bool RemoveSvc;
	bool SvcMode;
#endif
	bool EnableSecurity;
	bool DebugPprof;
	bool EnablePrometheus;
	bool EnableConnectionsStats;
	std::chrono::milliseconds PrometheusCollectPeriod;
	bool DebugAllocs;
	std::chrono::seconds TxIdleTimeout;
	std::chrono::seconds HttpReadTimeout;
	size_t MaxUpdatesSize;
	bool EnableGRPC;
	std::string GRPCAddr;
	size_t MaxHttpReqSize;
	size_t MaxHttpRspSize;
	std::chrono::seconds RPCQrIdleTimeout;
	int64_t AllocatorCacheLimit;
	float AllocatorCachePart;
	size_t BackgroundThreads;
	/// Mirror of the core embedding configuration, passed to every database. YAML section 'embedders', CLI flags '--embedders-*'.
	reindexer::EmbeddingRuntimeConfig Embedders;

	constexpr static std::string_view kDedicatedThreading = "dedicated";
	constexpr static std::string_view kSharedThreading = "shared";

	void SetHttpWriteTimeout(std::chrono::seconds val) noexcept;
	std::chrono::seconds HttpWriteTimeout() const noexcept {
		return defaultHttpWriteTimeout_ ? kDefaultHttpWriteTimeout : httpWriteTimeout_;
	}
	bool HasDefaultHttpWriteTimeout() const noexcept { return defaultHttpWriteTimeout_; }

protected:
	reindexer::Error fromYaml(YAML::Node& root);
	void embeddersFromYaml(const YAML::Node& node);

private:
	bool defaultHttpWriteTimeout_ = true;
	std::chrono::seconds httpWriteTimeout_;
	std::vector<std::string> args_;
#if REINDEX_WITH_GPERFTOOLS
	bool tcMallocIsAvailable_;
#endif	// REINDEX_WITH_GPERFTOOLS
};
// NOLINTEND(clang-analyzer-optin.performance.Padding)

}  // namespace reindexer_server
