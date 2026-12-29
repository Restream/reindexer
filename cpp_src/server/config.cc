#include "config.h"
#include "tools/errors.h"

#include <charconv>
#include <filesystem>
#include <limits>

#include "args/args.hpp"
#include "core/storage/storagefactory.h"
#include "core/storage/storagetype.h"
#include "reindexer_version.h"
#include "tools/catch_and_return.h"
#include "tools/fsops.h"
#include "yaml-cpp/yaml.h"

#include <filesystem>

namespace reindexer_server {

using reindexer::Error;

// The command line takes decimal digits. YAML takes the base from the prefix, like yaml-cpp: 0x for hexadecimal, a leading 0 for octal.
enum class [[nodiscard]] NumberBase : uint8_t { Decimal, FromPrefix };

// The whole text must be an integer without a minus sign that fits into `out`. A leading '+' is allowed.
template <typename T>
static Error parseUnsignedInteger(std::string_view name, std::string_view text, NumberBase base, T& out) noexcept {
	static_assert(std::is_unsigned_v<T>);
	std::string_view digits = text;
	if (!digits.empty() && digits.front() == '+') {
		digits.remove_prefix(1);
	}
	int radix = 10;
	if (base == NumberBase::FromPrefix && digits.size() > 1 && digits.front() == '0') {
		const bool hex = digits[1] == 'x' || digits[1] == 'X';
		radix = hex ? 16 : 8;
		digits.remove_prefix(hex ? 2 : 1);
	}
	uint64_t value = 0;
	const auto [end, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), value, radix);
	if (ec != std::errc() || end != digits.data() + digits.size() || value > std::numeric_limits<T>::max()) {
		return Error(errParams, "{}: '{}' is not an integer in the range 0..{}", name, text, std::numeric_limits<T>::max());
	}
	out = T(value);
	return {};
}

// The unsigned flags are read as text: the parser of the library turns a negative value into a large unsigned one.
template <typename T>
static Error applyUnsignedFlag(args::ValueFlag<std::string>& flag, std::string_view name, T& out) noexcept {
	return flag ? parseUnsignedInteger(name, args::get(flag), NumberBase::Decimal, out) : Error();
}

// A missing or null value keeps `out`. A wrong one throws, and fromYaml() turns the exception into errParseYAML.
template <typename T>
static void readUnsignedYaml(const YAML::Node& node, std::string_view name, T& out) {
	if (!node.IsDefined() || node.IsNull()) {
		return;
	}
	if (auto err = parseUnsignedInteger(name, node.as<std::string>(), NumberBase::FromPrefix, out); !err.ok()) {
		throw err;
	}
}

static Error makeWebRootAbsolute(std::string& webRoot) noexcept {
	try {
		const std::filesystem::path path(webRoot);
		if (webRoot.empty() || path.is_absolute()) {
			return {};
		}

		std::error_code ec;
		auto absolutePath = std::filesystem::absolute(path, ec);
		if (ec) {
			return Error(errParams, "Unable to make web root path '{}' absolute: {}", webRoot, ec.message());
		}
		webRoot = absolutePath.lexically_normal().string();
		return {};
	} CATCH_AND_RETURN
}

void ServerConfig::Reset() {
	args_.clear();
	WebRoot.clear();
	StorageEngine = "leveldb";
	HTTPAddr = "0.0.0.0:9088";
	RPCAddr = "0.0.0.0:6534";
	HTTPsAddr = "0.0.0.0:9089";
	RPCsAddr = "0.0.0.0:6535";
	RPCUnixAddr = "none";
	GRPCAddr = "0.0.0.0:16534";
	RPCThreadingMode = kSharedThreading;
	RPCUnixThreadingMode = kSharedThreading;
	HttpThreadingMode = kSharedThreading;
	LogLevel = "info";
	ServerLogLevel.clear();
	CoreLogLevel.clear();
	HttpLogLevel.clear();
	RpcLogLevel.clear();
	GrpcLogLevel.clear();
	ServerLog = "stdout";
	CoreLog = "stdout";
	HttpLog = "stdout";
	RpcLog = "stdout";
	GrpcLog.clear();
	AllowNamespaceLeak = true;
#ifndef _WIN32
	StoragePath = "/tmp/reindex";
	UserName.clear();
	DaemonPidFile = "reindexer.pid";
	Daemonize = false;
#else
	StoragePath = "\\reindexer";
	InstallSvc = false;
	RemoveSvc = false;
	SvcMode = false;
#endif
	StartWithErrors = false;
	EnableSecurity = false;
	DebugPprof = false;
	EnablePrometheus = false;
	PrometheusCollectPeriod = std::chrono::milliseconds(1000);
	DebugAllocs = false;
	EnableConnectionsStats = true;
	TxIdleTimeout = std::chrono::seconds(600);
	RPCQrIdleTimeout = std::chrono::seconds(600);
	HttpReadTimeout = std::chrono::seconds(0);
	httpWriteTimeout_ = kDefaultHttpWriteTimeout;
	MaxUpdatesSize = 1024 * 1024 * 1024;
	EnableGRPC = false;
	MaxHttpReqSize = 8 * 1024 * 1024;
	MaxHttpRspSize = 1024 * 1024 * 1024;
	AllocatorCacheLimit = -1;
	AllocatorCachePart = -1;
	// 0: thread count is chosen automatically based on the number of CPU cores.
	BackgroundThreads = 0;
	Embedders = reindexer::EmbeddingRuntimeConfig{};
}

reindexer::Error ServerConfig::ParseYaml(const std::string& yaml) {
	Error err;
	try {
		YAML::Node root = YAML::Load(yaml);
		err = fromYaml(root);
	} catch (const YAML::Exception& ex) {
		err = Error(errParseYAML, "Error with config string. Reason: '{}'", ex.what());
	}
	return err.ok() ? makeWebRootAbsolute(WebRoot) : err;
}

Error ServerConfig::ParseFile(const std::string& filePath) {
	Error err;
	try {
		if (!std::filesystem::is_regular_file(filePath)) {
			return Error(errParams, "'{}' is not a regular file", filePath);
		}
		YAML::Node root = YAML::LoadFile(filePath);
		err = fromYaml(root);
	} catch (const YAML::Exception& ex) {
		err = Error(errParseYAML, "Error with config file '{}'. Reason: {}", filePath, ex.what());
	}
	return err.ok() ? makeWebRootAbsolute(WebRoot) : err;
}

Error ServerConfig::ParseCmd(int argc, char* argv[]) {
	using reindexer::fs::GetDirPath;
#ifndef LINK_RESOURCES
	WebRoot = GetDirPath(argv[0]);
#endif
	args_.assign(argv, argv + argc);

	args::ArgumentParser parser("reindexer server");
	args::HelpFlag help(parser, "help", "Show this message", {'h', "help"});
	args::ActionFlag version(parser, "", "Reindexer version", {'v', "version"},
							 []() { throw Error(errLogic, fmt::format("Reindexer version: {}", REINDEX_VERSION)); });
	args::Flag securityF(parser, "", "Enable per-user security", {"security"});
	args::ValueFlag<std::string> configF(parser, "CONFIG", "Path to reindexer config file", {'c', "config"}, args::Options::Single);
	args::Flag startWithErrorsF(parser, "", "Allow to start reindexer with DB's load errors, including embedder models that fail to load",
								{"startwitherrors"});

	args::Group dbGroup(parser, "Database options");
	args::ValueFlag<std::string> storageF(dbGroup, "PATH", "path to 'reindexer' storage", {'s', "db"}, StoragePath, args::Options::Single);
	auto availableStorageTypes = reindexer::datastorage::StorageFactory::getAvailableTypes();
	std::string availabledStorages;
	for (const auto& type : availableStorageTypes) {
		if (!availabledStorages.empty()) {
			availabledStorages.append(", ");
		}
		availabledStorages.append("'" + reindexer::datastorage::StorageTypeToString(type) + "'");
	}
	args::ValueFlag<std::string> storageEngineF(dbGroup, "NAME", "'reindexer' storage engine (" + availabledStorages + ")", {'e', "engine"},
												StorageEngine, args::Options::Single);
	args::Flag autorepairF(dbGroup, "", "Deprecated. Does nothing", {"autorepair"});
	args::Flag disableNamespaceLeakF(dbGroup, "", "Disable namespaces leak on database destruction (may slow down server's termination)",
									 {"disable-ns-leak"});

	args::Group netGroup(parser, "Network options");
	args::ValueFlag<std::string> httpAddrF(netGroup, "PORT", "http listen host:port", {'p', "httpaddr"}, HTTPAddr, args::Options::Single);
	args::ValueFlag<std::string> httpsAddrF(netGroup, "TLS-PORT", "https listen host:port", {"httpsaddr"}, HTTPsAddr,
											args::Options::Single);
	args::ValueFlag<std::string> rpcAddrF(netGroup, "RPORT", "RPC listen host:port", {'r', "rpcaddr"}, RPCAddr, args::Options::Single);
	args::ValueFlag<std::string> rpcsAddrF(netGroup, "RPC-TLS-PORT", "RPC with TLS support listen host:port", {"rpcsaddr"}, RPCsAddr,
										   args::Options::Single);
	args::ValueFlag<std::string> sslCertPathF(netGroup, "SSL Certificate PATH", "path to ssl certificate", {"ssl-cert"}, SslCertPath,
											  args::Options::Single);
	args::ValueFlag<std::string> sslKeyPathF(netGroup, "SSL Private Key PATH", "path to ssl key", {"ssl-key"}, SslKeyPath,
											 args::Options::Single);
#ifndef _WIN32
	args::ValueFlag<std::string> rpcUnixAddrF(netGroup, "URPORT", "RPC listen path (unix domain socket)", {"urpcaddr"}, RPCUnixAddr,
											  args::Options::Single);
#endif	// !_WIN32
	args::Flag enableClusterF(netGroup, "", "***deprecated***. Will be ignored by reindexer", {"enable-cluster"});
	args::ValueFlag<std::string> httpThreadingModeF(netGroup, "HTHREADING", "HTTP connections threading mode: shared or dedicated",
													{"http-threading"}, HttpThreadingMode, args::Options::Single);
	args::ValueFlag<std::string> rpcThreadingModeF(netGroup, "RTHREADING", "RPC connections threading mode: shared or dedicated",
												   {'X', "rpc-threading"}, RPCThreadingMode, args::Options::Single);
#ifndef _WIN32
	args::ValueFlag<std::string> rpcUnixThreadingModeF(netGroup, "URTHREADING",
													   "RPC connections threading mode: shared or dedicated (unix domain socket)",
													   {"urpc-threading"}, RPCUnixThreadingMode, args::Options::Single);
#endif	// _WIN32
	args::ValueFlag<std::string> MaxHttpReqSizeF(
		netGroup, "", "Max HTTP request size in bytes. Default value is 8 MB. 0 is 'unlimited', hovewer, stream mode is not supported",
		{"max-http-req"}, args::Options::Single);
	args::ValueFlag<std::string> MaxHttpRspSizeF(netGroup, "", "Max HTTP response size in bytes. Default value is 1 GB. 0 is 'unlimited'",
												 {"max-http-rsp"}, args::Options::Single);
#if defined(WITH_GRPC)
	args::ValueFlag<std::string> grpcAddrF(netGroup, "GPORT", "GRPC listen host:port", {'g', "grpcaddr"}, RPCAddr, args::Options::Single);
	args::Flag grpcF(netGroup, "", "Enable gRpc service", {"grpc"});
#endif
	args::ValueFlag<std::string> webRootF(netGroup, "PATH", "web root. This path if set overrides linked-in resources", {'w', "webroot"},
										  WebRoot, args::Options::Single);
	args::ValueFlag<int> httpReadTimeoutF(netGroup, "", "timeout (s) for HTTP read operations (i.e. selects, get meta and others)",
										  {"http-read-timeout"}, HttpReadTimeout.count(), args::Options::Single);
	args::ValueFlag<int> httpWriteTimeoutF(
		netGroup, "", "timeout (s) for HTTP write operations (i.e. update, delete, put meta, add index and others). May not be set to 0",
		{"http-write-timeout"}, kDefaultHttpWriteTimeout.count(), args::Options::Single);
	args::ValueFlag<std::string> maxUpdatesSizeF(netGroup, "", "Maximum cached updates size", {"updatessize"}, args::Options::Single);
	args::Flag pprofF(netGroup, "", "Enable pprof http handler", {'f', "pprof"});
	args::ValueFlag<int> txIdleTimeoutF(netGroup, "", "http transactions idle timeout (s)", {"tx-idle-timeout"}, TxIdleTimeout.count(),
										args::Options::Single);
	args::ValueFlag<int> rpcQrIdleTimeoutF(netGroup, "",
										   "RPC query results idle timeout (s). Expiration check timer has dynamic period, so this timeout "
										   "may float in range of ~20 seconds. 0 means 'disabled'. Default values is 600 seconds",
										   {"rpc-qr-idle-timeout"}, RPCQrIdleTimeout.count(), args::Options::Single);

	args::Group metricsGroup(parser, "Metrics options");
	args::Flag prometheusF(metricsGroup, "", "Enable prometheus handler", {"prometheus"});
	args::ValueFlag<int> prometheusPeriodF(metricsGroup, "", "Prometheus stats collect period (ms)", {"prometheus-period"},
										   PrometheusCollectPeriod.count(), args::Options::Single);
	args::Flag clientsConnectionsStatF(metricsGroup, "", "Enable client connection statistic", {"clientsstats"});

	args::Group logGroup(parser, "Logging options");
	args::ValueFlag<std::string> logLevelF(logGroup, "",
										   "default log level for all loggers (none, warning, error, info, trace). Use component-specific "
										   "loglevel options to override it for a particular logger",
										   {'l', "loglevel"}, LogLevel, args::Options::Single);
	args::ValueFlag<std::string> serverLogLevelF(logGroup, "", "server log level (none, warning, error, info, trace)", {"server-loglevel"},
												 ServerLogLevel, args::Options::Single);
	args::ValueFlag<std::string> coreLogLevelF(logGroup, "", "core log level (none, warning, error, info, trace)", {"core-loglevel"},
											   CoreLogLevel, args::Options::Single);
	args::ValueFlag<std::string> httpLogLevelF(logGroup, "", "HTTP log level (none, warning, error, info, trace)", {"http-loglevel"},
											   HttpLogLevel, args::Options::Single);
	args::ValueFlag<std::string> rpcLogLevelF(logGroup, "", "RPC log level (none, warning, error, info, trace)", {"rpc-loglevel"},
											  RpcLogLevel, args::Options::Single);
	args::ValueFlag<std::string> grpcLogLevelF(logGroup, "", "GRPC log level (none, warning, error, info, trace)", {"grpc-loglevel"},
											   GrpcLogLevel, args::Options::Single);
	args::ValueFlag<std::string> serverLogF(logGroup, "", "Server log file", {"serverlog"}, ServerLog, args::Options::Single);
	args::ValueFlag<std::string> coreLogF(logGroup, "", "Core log file", {"corelog"}, CoreLog, args::Options::Single);
	args::ValueFlag<std::string> httpLogF(logGroup, "", "Http log file", {"httplog"}, HttpLog, args::Options::Single);
	args::ValueFlag<std::string> rpcLogF(logGroup, "", "Rpc log file", {"rpclog"}, RpcLog, args::Options::Single);
	args::ValueFlag<std::string> grpcLogF(logGroup, "", "GRPC log file", {"grpclog"}, GrpcLog, args::Options::Single);
	args::Flag logAllocsF(netGroup, "", "Log operations allocs statistics", {'a', "allocs"});

#ifndef _WIN32
	args::Group unixDaemonGroup(parser, "Unix daemon options");
	args::ValueFlag<std::string> userF(unixDaemonGroup, "USER", "System user name", {'u', "user"}, UserName, args::Options::Single);
	args::Flag daemonizeF(unixDaemonGroup, "", "Run in daemon mode", {'d', "daemonize"});
	args::ValueFlag<std::string> daemonPidFileF(unixDaemonGroup, "", "Custom daemon pid file", {"pidfile"}, DaemonPidFile,
												args::Options::Single);
#else
	args::Group winSvcGroup(parser, "Windows service options");
	args::Flag installF(winSvcGroup, "", "Install reindexer windows service", {"install"});
	args::Flag removeF(winSvcGroup, "", "Remove reindexer windows service", {"remove"});
	args::Flag serviceF(winSvcGroup, "", "Run in service mode", {"service"});
#endif

#if REINDEX_WITH_GPERFTOOLS
	std::string allocatorNote{""};
	if (!tcMallocIsAvailable_) {
		allocatorNote = "\n! NOTE !: Reindexer was compiled with tcmalloc, but tcmalloc shared library is not linked.";
	}
	args::Group systemGroup(parser, "Common system options");
	args::ValueFlag<int64_t> allocatorCacheLimit(
		systemGroup, "", "Recommended maximum free cache size of tcmalloc memory allocator in bytes" + allocatorNote,
		{"allocator-cache-limit"}, AllocatorCacheLimit, args::Options::Single);

	args::ValueFlag<float> allocatorCachePart(
		systemGroup, "",
		"Recommended maximum cache size of tcmalloc memory allocator in relation to total reindexer allocated memory size, in units" +
			allocatorNote,
		{"allocator-cache-part"}, AllocatorCachePart, args::Options::Single);
#endif

	args::Group backgroundGroup(parser, "Background threads options");
	args::ValueFlag<std::string> backgroundThreadsF(
		backgroundGroup, "",
		"Number of threads for process-wide background pool (fulltext and other indexes). "
		"0 (default) means the thread count is chosen automatically based on the number of CPU cores",
		{"background-threads"}, args::Options::Single);

	args::Group embeddersGroup(parser, "Embedders options");
	args::ValueFlag<std::string> embeddersIntraOpThreadsF(
		embeddersGroup, "N",
		"Threads the embedding module uses inside one operator, 0..65535. 0 (default) picks the number of logical processors with "
		"a cap. Process-wide: fixed by the first model load of the process that reaches the initialization of the module, even if the "
		"load then fails",
		{"embedders-intra-op-threads"}, args::Options::Single);
	args::ValueFlag<std::string> embeddersMaxConcurrencyF(
		embeddersGroup, "N",
		"Embedding calls that may run at the same time on one model, 0..65535. 0 (default) picks the "
		"number of logical processors with a cap",
		{"embedders-max-concurrency"}, args::Options::Single);

	try {
		parser.ParseCLI(argc, argv);
	} catch (const args::Help&) {
		return Error(errLogic, parser.Help());
	} catch (const Error& v) {
		return v;
	} catch (const args::Error& e) {
		return Error(errParams, "{}\n{}", e.what(), parser.Help());
	}

	if (configF) {
		auto err = ParseFile(args::get(configF));
		if (!err.ok()) {
			return err;
		}
	}

	if (storageF) {
		StoragePath = args::get(storageF);
	}

	if (sslCertPathF) {
		SslCertPath = args::get(sslCertPathF);
	}
	if (sslKeyPathF) {
		SslKeyPath = args::get(sslKeyPathF);
	}
	if (storageEngineF) {
		StorageEngine = args::get(storageEngineF);
	}
	if (startWithErrorsF) {
		StartWithErrors = args::get(startWithErrorsF);
	}
	if (disableNamespaceLeakF) {
		AllowNamespaceLeak = !args::get(disableNamespaceLeakF);
	}
	if (logLevelF) {
		LogLevel = args::get(logLevelF);
	}
	if (serverLogLevelF) {
		ServerLogLevel = args::get(serverLogLevelF);
	}
	if (coreLogLevelF) {
		CoreLogLevel = args::get(coreLogLevelF);
	}
	if (httpLogLevelF) {
		HttpLogLevel = args::get(httpLogLevelF);
	}
	if (rpcLogLevelF) {
		RpcLogLevel = args::get(rpcLogLevelF);
	}
	if (grpcLogLevelF) {
		GrpcLogLevel = args::get(grpcLogLevelF);
	}
	if (httpAddrF) {
		HTTPAddr = args::get(httpAddrF);
	}
	if (rpcAddrF) {
		RPCAddr = args::get(rpcAddrF);
	}
	if (httpsAddrF) {
		HTTPsAddr = args::get(httpsAddrF);
	}
	if (rpcsAddrF) {
		RPCsAddr = args::get(rpcsAddrF);
	}

	if (rpcThreadingModeF) {
		RPCThreadingMode = args::get(rpcThreadingModeF);
	}
	if (httpThreadingModeF) {
		HttpThreadingMode = args::get(httpThreadingModeF);
	}
	if (webRootF) {
		WebRoot = args::get(webRootF);
	}
	if (auto err = applyUnsignedFlag(MaxHttpReqSizeF, "--max-http-req", MaxHttpReqSize); !err.ok()) {
		return err;
	}
	if (auto err = applyUnsignedFlag(MaxHttpRspSizeF, "--max-http-rsp", MaxHttpRspSize); !err.ok()) {
		return err;
	}
#ifndef _WIN32
	if (rpcUnixAddrF) {
		RPCUnixAddr = args::get(rpcUnixAddrF);
	}
	if (rpcUnixThreadingModeF) {
		RPCUnixThreadingMode = args::get(rpcUnixThreadingModeF);
	}
	if (userF) {
		UserName = args::get(userF);
	}
	if (daemonizeF) {
		Daemonize = args::get(daemonizeF);
	}
	if (daemonPidFileF) {
		DaemonPidFile = args::get(daemonPidFileF);
	}
#else
	if (installF) {
		InstallSvc = args::get(installF);
	}
	if (removeF) {
		RemoveSvc = args::get(removeF);
	}
	if (serviceF) {
		SvcMode = args::get(serviceF);
	}

#endif

#if REINDEX_WITH_GPERFTOOLS
	if (allocatorCacheLimit) {
		AllocatorCacheLimit = args::get(allocatorCacheLimit);
	}
	if (allocatorCachePart) {
		AllocatorCachePart = args::get(allocatorCachePart);
	}
#endif

	if (securityF) {
		EnableSecurity = args::get(securityF);
	}
#if defined(WITH_GRPC)
	if (grpcF) {
		EnableGRPC = args::get(grpcF);
	}
	if (grpcAddrF) {
		GRPCAddr = args::get(grpcAddrF);
	}
#endif
	if (serverLogF) {
		ServerLog = args::get(serverLogF);
	}
	if (coreLogF) {
		CoreLog = args::get(coreLogF);
	}
	if (httpLogF) {
		HttpLog = args::get(httpLogF);
	}
	if (rpcLogF) {
		RpcLog = args::get(rpcLogF);
	}
	if (grpcLogF) {
		GrpcLog = args::get(grpcLogF);
	}
	if (pprofF) {
		DebugPprof = args::get(pprofF);
	}
	if (prometheusF) {
		EnablePrometheus = args::get(prometheusF);
	}
	if (prometheusPeriodF) {
		PrometheusCollectPeriod = std::chrono::milliseconds(args::get(prometheusPeriodF));
	}
	if (clientsConnectionsStatF) {
		EnableConnectionsStats = args::get(clientsConnectionsStatF);
	}
	if (httpReadTimeoutF) {
		HttpReadTimeout = std::chrono::seconds(args::get(httpReadTimeoutF));
	}
	if (httpWriteTimeoutF) {
		SetHttpWriteTimeout(std::chrono::seconds(args::get(httpWriteTimeoutF)));
	}
	if (logAllocsF) {
		DebugAllocs = args::get(logAllocsF);
	}
	if (txIdleTimeoutF) {
		TxIdleTimeout = std::chrono::seconds(args::get(txIdleTimeoutF));
	}
	if (rpcQrIdleTimeoutF) {
		RPCQrIdleTimeout = std::chrono::seconds(args::get(rpcQrIdleTimeoutF));
	}
	if (auto err = applyUnsignedFlag(maxUpdatesSizeF, "--updatessize", MaxUpdatesSize); !err.ok()) {
		return err;
	}
	if (auto err = applyUnsignedFlag(backgroundThreadsF, "--background-threads", BackgroundThreads); !err.ok()) {
		return err;
	}
	if (auto err = applyUnsignedFlag(embeddersIntraOpThreadsF, "--embedders-intra-op-threads", Embedders.intraOpNumThreads); !err.ok()) {
		return err;
	}
	if (auto err = applyUnsignedFlag(embeddersMaxConcurrencyF, "--embedders-max-concurrency", Embedders.maxConcurrency); !err.ok()) {
		return err;
	}

	return makeWebRootAbsolute(WebRoot);
}

void ServerConfig::SetHttpWriteTimeout(std::chrono::seconds val) noexcept {
	if (val.count() > 0) {
		httpWriteTimeout_ = val;
		defaultHttpWriteTimeout_ = false;
	} else {
		httpWriteTimeout_ = kDefaultHttpWriteTimeout;
		defaultHttpWriteTimeout_ = true;
	}
}

reindexer::Error ServerConfig::fromYaml(YAML::Node& root) {
	try {
		AllowNamespaceLeak = root["db"]["ns_leak"].as<bool>(AllowNamespaceLeak);
		StoragePath = root["storage"]["path"].as<std::string>(StoragePath);
		StorageEngine = root["storage"]["engine"].as<std::string>(StorageEngine);
		StartWithErrors = root["storage"]["startwitherrors"].as<bool>(StartWithErrors);
		LogLevel = root["logger"]["loglevel"].as<std::string>(LogLevel);
		ServerLogLevel = root["logger"]["server_loglevel"].as<std::string>(ServerLogLevel);
		CoreLogLevel = root["logger"]["core_loglevel"].as<std::string>(CoreLogLevel);
		HttpLogLevel = root["logger"]["http_loglevel"].as<std::string>(HttpLogLevel);
		RpcLogLevel = root["logger"]["rpc_loglevel"].as<std::string>(RpcLogLevel);
		GrpcLogLevel = root["logger"]["grpc_loglevel"].as<std::string>(GrpcLogLevel);
		ServerLog = root["logger"]["serverlog"].as<std::string>(ServerLog);
		CoreLog = root["logger"]["corelog"].as<std::string>(CoreLog);
		HttpLog = root["logger"]["httplog"].as<std::string>(HttpLog);
		RpcLog = root["logger"]["rpclog"].as<std::string>(RpcLog);
		GrpcLog = root["logger"]["grpclog"].as<std::string>(GrpcLog);
		SslCertPath = root["net"]["ssl_cert"].as<std::string>(SslCertPath);
		SslKeyPath = root["net"]["ssl_key"].as<std::string>(SslKeyPath);
		HTTPAddr = root["net"]["httpaddr"].as<std::string>(HTTPAddr);
		HTTPsAddr = root["net"]["httpsaddr"].as<std::string>(HTTPsAddr);
		RPCAddr = root["net"]["rpcaddr"].as<std::string>(RPCAddr);
		RPCsAddr = root["net"]["rpcsaddr"].as<std::string>(RPCsAddr);
		RPCThreadingMode = root["net"]["rpc_threading"].as<std::string>(RPCThreadingMode);
		HttpThreadingMode = root["net"]["http_threading"].as<std::string>(HttpThreadingMode);
		WebRoot = root["net"]["webroot"].as<std::string>(WebRoot);
		if (root["net"]["max_updates_size"].IsDefined()) {
			readUnsignedYaml(root["net"]["max_updates_size"], "net.max_updates_size", MaxUpdatesSize);
		} else {
			// Deprecated naming. TODO: Remove it some day
			readUnsignedYaml(root["net"]["maxupdatessize"], "net.maxupdatessize", MaxUpdatesSize);
		}
		EnableSecurity = root["net"]["security"].as<bool>(EnableSecurity);
		EnableGRPC = root["net"]["grpc"].as<bool>(EnableGRPC);
		GRPCAddr = root["net"]["grpcaddr"].as<std::string>(GRPCAddr);
		TxIdleTimeout = std::chrono::seconds(root["net"]["tx_idle_timeout"].as<int>(TxIdleTimeout.count()));
		HttpReadTimeout = std::chrono::seconds(root["net"]["http_read_timeout"].as<int>(HttpReadTimeout.count()));
		RPCQrIdleTimeout = std::chrono::seconds(root["net"]["rpc_qr_idle_timeout"].as<int>(RPCQrIdleTimeout.count()));
		const auto httpWriteTimeout = root["net"]["http_write_timeout"].as<int>(-1);
		SetHttpWriteTimeout(std::chrono::seconds(httpWriteTimeout));

		readUnsignedYaml(root["net"]["max_http_rsp_size"], "net.max_http_rsp_size", MaxHttpRspSize);
		if (root["net"]["max_http_req_size"].IsDefined()) {
			readUnsignedYaml(root["net"]["max_http_req_size"], "net.max_http_req_size", MaxHttpReqSize);
		} else {
			// Deprecated naming. TODO: Remove it some day
			readUnsignedYaml(root["net"]["max_http_body_size"], "net.max_http_body_size", MaxHttpReqSize);
		}
		EnablePrometheus = root["metrics"]["prometheus"].as<bool>(EnablePrometheus);
		PrometheusCollectPeriod = std::chrono::milliseconds(root["metrics"]["collect_period"].as<int>(PrometheusCollectPeriod.count()));
		EnableConnectionsStats = root["metrics"]["clientsstats"].as<bool>(EnableConnectionsStats);
#ifndef _WIN32
		RPCUnixAddr = root["net"]["urpcaddr"].as<std::string>(RPCUnixAddr);
		RPCUnixThreadingMode = root["net"]["urpc_threading"].as<std::string>(RPCUnixThreadingMode);
		UserName = root["system"]["user"].as<std::string>(UserName);
		Daemonize = root["system"]["daemonize"].as<bool>(Daemonize);
		DaemonPidFile = root["system"]["pidfile"].as<std::string>(DaemonPidFile);
#endif
		AllocatorCacheLimit = root["system"]["allocator_cache_limit"].as<int64_t>(AllocatorCacheLimit);
		AllocatorCachePart = root["system"]["allocator_cache_part"].as<float_t>(AllocatorCachePart);
		readUnsignedYaml(root["system"]["background_threads"], "system.background_threads", BackgroundThreads);

		DebugAllocs = root["debug"]["allocs"].as<bool>(DebugAllocs);
		DebugPprof = root["debug"]["pprof"].as<bool>(DebugPprof);
		embeddersFromYaml(root["embedders"]);
	} catch (const std::exception& ex) {
		return Error(errParseYAML, "Unable to parse YML server config: {}", ex.what());
	}
	return {};
}

// Throws on a wrong value; fromYaml() turns the exception into errParseYAML.
void ServerConfig::embeddersFromYaml(const YAML::Node& node) {
	if (!node.IsDefined() || node.IsNull()) {
		return;
	}
	if (!node.IsMap()) {
		throw Error(errParseYAML, "'embedders' must be a map");
	}
	readUnsignedYaml(node["intra_op_num_threads"], "embedders.intra_op_num_threads", Embedders.intraOpNumThreads);
	readUnsignedYaml(node["max_concurrency"], "embedders.max_concurrency", Embedders.maxConcurrency);
}

}  // namespace reindexer_server
