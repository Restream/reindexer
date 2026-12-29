#include "reindexerimpl.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <thread>
#include <tuple>
#include "cluster/clustercontrolrequest.h"
#include "cluster/clusterizator.h"
#include "cluster/replication/rolesyncstatus.h"
#include "core/activity/activity_container.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/protobufschemabuilder.h"
#include "core/defnsconfigs.h"
#include "core/embedding/embedder.h"
#include "core/embedding/embedderscache.h"
#include "core/embedding/model_registry.h"
#include "core/embedding/put_session.h"
#include "core/ft/functions/ft_function.h"
#include "core/function/precomputed_values.h"
#include "core/iclientsstats.h"
#include "core/id_type.h"
#include "core/index/index.h"
#include "core/query/functions_optimizations.h"
#include "core/query/sql/sql_suggestions.h"
#include "core/query/sql/sqlsuggester.h"
#include "core/schema.h"
#include "core/storage/storagefactory.h"
#include "debug/crashqueryreporter.h"
#include "rx_selector.h"
#include "server/outputparameters.h"
#include "tools/alloc_ext/tc_malloc_extension.h"
#include "tools/background_thread_pool.h"
#include "tools/catch_and_return.h"
#include "tools/errors.h"
#include "tools/fsops.h"
#include "tools/hardware_concurrency.h"
#include "tools/logger.h"
#include "vendor/gason/gason.h"

#include "core/query/query_impl.h"
#include "debug/backtrace.h"
#include "debug/terminate_handler.h"

static std::once_flag initTerminateHandlerFlag;

using namespace std::placeholders;
using reindexer::updates::UpdateRecord;
using namespace std::string_view_literals;

namespace reindexer {

constexpr std::string_view kStoragePlaceholderFilename{".reindexer.storage"};
const std::string kReplicationConfFilename{"replication.conf"};
constexpr std::string_view kClusterConfFilename{"cluster.conf"};
constexpr std::string_view kShardingConfFilename{"sharding.conf"};
constexpr char kReplicationConfigType[] = "replication";
constexpr char kShardingConfigType[] = "sharding";
constexpr std::string_view kActionConfigType{"action"};
constexpr std::string_view kWildcard{"*"};

constexpr unsigned kStorageLoadingThreads = 6;
constexpr auto kLocalCallsTimeout = std::chrono::seconds(300);
constexpr uint32_t kDefaultEmbeddingBatchSize = 100;

static unsigned ConcurrentNamespaceLoaders() noexcept {
	const auto hwConc = hardware_concurrency();
	if (hwConc <= 4) {
		return 1;
	} else if (hwConc < 8) {  // '<' is not a typo
		return 2;
	} else if (hwConc <= 16) {
		return 3;
	} else if (hwConc <= 24) {
		return 4;
	} else if (hwConc < 32) {  // '<' is not a typo
		return 5;
	} else if (hwConc <= 42) {
		return 6;
	}
	return 10;
}

ReindexerImpl::ReindexerImpl(ReindexerConfig cfg, ActivityContainer& activities, CallbackMap&& proxyCallbacks)
	: asyncReplConfig_(*this),
	  clusterManager_(std::make_unique<cluster::ClusterManager>(*this, cfg.maxReplUpdatesSize)),
	  nsLock_(*clusterManager_, *this),
	  activities_(activities),
	  storageType_(datastorage::StorageType::LevelDB),
	  config_(std::move(cfg)),
	  proxyCallbacks_(std::move(proxyCallbacks)),
	  observers_(config_.dbName, *clusterManager_, config_.maxReplUpdatesSize),
	  embeddersCache_{std::make_shared<EmbeddersCache>()},
	  modelRegistry_{std::make_shared<embedding::ModelRegistry>(config_.embedding)} {
	std::ignore = GetBackgroundThreadPool(config_.backgroundThreads);
	configProvider_.setHandler(ProfilingConf, std::bind(&ReindexerImpl::onProfilingConfigLoad, this));
	configProvider_.setHandler(EmbeddersConf, std::bind(&ReindexerImpl::onEmbeddersConfigLoad, this));
	replCfgHandlerID_ =
		configProvider_.setHandler([this](const ReplicationConfigData& cfg) noexcept { observers_.SetEventsServerID(cfg.serverID); });
	shardingConfig_.setHandled([this](const ShardinConfigPtr& cfg) noexcept {
		observers_.SetEventsShardID(cfg ? cfg->thisShardId : ShardingKeyType::NotSetShard);
	});

	configWatchers_.emplace_back(
		kReplicationConfFilename,
		[this](const std::string& yaml) { return tryLoadConfFromYAML<kReplicationConfigType, ReplicationConfigData>(yaml); },
		[this](const std::string& filename) { return tryLoadConfFromFile<kReplicationConfigType, ReplicationConfigData>(filename); });
	configWatchers_.emplace_back(
		kAsyncReplicationConfFilename,
		[this](const std::string& yaml) { return tryLoadConfFromYAML<kAsyncReplicationConfigType, cluster::AsyncReplConfigData>(yaml); },
		[this](const std::string& filename) {
			return tryLoadConfFromFile<kAsyncReplicationConfigType, cluster::AsyncReplConfigData>(filename);
		});
	backgroundThread_.Run([this](net::ev::dynamic_loop& loop) { this->backgroundRoutine(loop); });

#ifdef REINDEX_WITH_GPERFTOOLS
	if (alloc_ext::TCMallocIsAvailable()) {
		heapWatcher_ = TCMallocHeapWatcher(alloc_ext::instance(), config_.allocatorCacheLimit, config_.allocatorCachePart);
	}
#endif

	annCachingThread_.Run([this](net::ev::dynamic_loop& loop) { this->annCachingRoutine(loop); });
	storageFlushingThread_.Run([this](net::ev::dynamic_loop& loop) { this->storageFlushingRoutine(loop); });
	std::call_once(initTerminateHandlerFlag, []() {
		debug::terminate_handler_init();
		debug::backtrace_set_crash_query_reporter(&reindexer::PrintCrashedQuery);
	});
}

ReindexerImpl::~ReindexerImpl() {
	if (replCfgHandlerID_.has_value()) {
		configProvider_.unsetHandler(*replCfgHandlerID_);
	}
	for (auto& ns : namespaces_) {
		// Add extra checks to avoid GCC 13 warnings in Release build. Actually namespaces are never null
		if (ns.second) {
			if (auto mainNs = ns.second->getMainNs(); mainNs) {
				mainNs->SetDestroyFlag();
			}
		}
	}

	dbDestroyed_ = true;
	clusterManager_->Stop();
	backgroundThread_.Stop();
	annCachingThread_.Stop();
	storageFlushingThread_.Stop();
	// Upload sessions may keep the registry alive after the database, so the registry is closed here.
	modelRegistry_->Shutdown();

	const RdxContext dummyCtx;
	for (auto& ns : namespaces_) {
		if (ns.second) {
			// Explicit storage close. Just in case if some Items or QueryResults are still holding namespace pointers (which is
			// usually incorrect)
			if (auto mainNs = ns.second->getMainNs(); mainNs && mainNs.ref_count() > 2) {
				try {
					ns.second->CloseStorage(dummyCtx);
				} catch (std::exception& e) {
					logFmt(LogError, "Unable to close namespace '{}' on database destruction: {}", ns.first, e.what());
				}
			}
		}
	}
}

ReindexerImpl::StatsLocker::StatsLocker() {
	mtxMap_.try_emplace(kMemStatsNamespace);
	mtxMap_.try_emplace(kPerfStatsNamespace);
	mtxMap_.try_emplace(kNamespacesNamespace);
	// kQueriesPerfStatsNamespace - lock is not required
	// kActivityStatsNamespace - lock is not required
	// kClientsStatsNamespace - lock is not required
}

ReindexerImpl::StatsLocker::StatsLockT ReindexerImpl::StatsLocker::LockIfRequired(std::string_view sysNsName, const RdxContext& ctx) {
	auto found = mtxMap_.find(sysNsName);
	if (found != mtxMap_.end()) {
		return StatsLockT(found->second, ctx);
	}
	// Do not create any lock, if namespace does not preset in the map
	return StatsLockT();
}

Error ReindexerImpl::enableStorage(const std::string& storagePath) {
	if (!storagePath_.empty()) {
		return Error(errParams, "Storage already enabled");
	}

	if (storagePath.empty()) {
		return {};
	}
	if (fs::MkDirAll(storagePath) < 0) {
		return Error(errParams, "Can't create directory '{}' for reindexer storage - reason {}", storagePath, strerror(errno));
	}

	std::vector<fs::DirEntry> dirEntries;
	bool isEmpty = true;
	bool isHaveConfig = false;
	if (fs::ReadDir(storagePath, dirEntries) < 0) {
		return Error(errParams, "Can't read contents of directory '{}' for reindexer storage - reason {}", storagePath, strerror(errno));
	}
	for (auto& entry : dirEntries) {
		if (entry.name != "." && entry.name != ".." && entry.name != kStoragePlaceholderFilename) {
			isEmpty = false;
		}
		if (entry.name == kConfigNamespace) {
			isHaveConfig = true;
		}
	}

	if (!isEmpty) {
		std::string content;
		int res = fs::ReadFile(fs::JoinPath(storagePath, kStoragePlaceholderFilename), content);
		if (res >= 0) {
			auto currentStorageType = datastorage::StorageType::LevelDB;
			try {
				currentStorageType = datastorage::StorageTypeFromString(content);
			} catch (const Error&) {
				return Error(errParams,
							 "Cowardly refusing to use directory '{}' - it's not empty and contains reindexer placeholder with unexpected "
							 "content: \"{}\"",
							 storagePath, content);
			}
			if (storageType_ != currentStorageType) {
				logFmt(LogWarning, "Placeholder content doesn't correspond to chosen storage type. Forcing \"{}\"", content);
				storageType_ = currentStorageType;
			}
		} else {
			return Error(errParams, "Cowardly refusing to use directory '{}' - it's not empty and doesn't contain reindexer placeholder",
						 storagePath);
		}
	} else {
		FILE* f = fopen(fs::JoinPath(storagePath, kStoragePlaceholderFilename).c_str(), "w");
		if (f) {
			auto storageName = datastorage::StorageTypeToString(storageType_);
			int res = fwrite(storageName.c_str(), storageName.size(), 1, f);
			int errnoSv = errno;
			fclose(f);
			if (res != 1) {
				return Error(errParams, "Can't create placeholder in directory '{}' for reindexer storage - reason {}", storagePath,
							 strerror(errnoSv));
			}

		} else {
			return Error(errParams, "Can't create placeholder in directory '{}' for reindexer storage - reason {}", storagePath,
						 strerror(errno));
		}
	}

	storagePath_ = storagePath;

	auto err = embeddersCache_->EnableStorage(storagePath_, storageType_);
	if (!err.ok()) {
		return Error(err.code(), "Failed to activate storage for embedders cache: '%s'", err.what());
	}
	// Connect() checks ModelRegistry::LoadErrors() unless ConnectOpts::AllowEmbedderErrors() is set.
	if (err = modelRegistry_->EnableStorage(storagePath_, storageType_); !err.ok()) {
		logFmt(LogError, "{}", err.what());
	}

	Error res;
	if (isHaveConfig) {
		res = openNamespace(kConfigNamespace, IsDBInitCall_True, StorageOpts().Enabled().CreateIfMissing(), {}, RdxContext());
	}
	for (auto& watcher : configWatchers_) {
		watcher.SetDirectory(storagePath_);
	}
	err = readClusterConfigFile();
	if (!err.ok() && res.ok()) {
		res = Error(err.code(), "Failed to read cluster config file: '{}'", err.what());
	}
	err = readShardingConfigFile();
	if (!err.ok() && res.ok()) {
		res = Error(err.code(), "Failed to read sharding config file: '{}'", err.what());
	}

	return res;
}

Error ReindexerImpl::Connect(const std::string& dsn, ConnectOpts opts) {
	auto checkReplConf = [this](const ConnectOpts& opts) {
		if (opts.HasExpectedClusterID()) {
			auto replConfig = configProvider_.GetReplicationConfig();
			if (replConfig.clusterID != opts.ExpectedClusterID()) {
				return Error(errReplParams, "Expected leader's cluster ID({}) is not equal to actual cluster ID({})",
							 opts.ExpectedClusterID(), replConfig.clusterID);
			}
		}
		return Error();
	};
	if (connected_.load(std::memory_order_relaxed)) {
		return checkReplConf(opts);
	}
	std::string path = dsn;
	if (dsn.compare(0, 10, "builtin://") == 0) {
		path = dsn.substr(10);
	}

	switch (opts.StorageType()) {
		case kStorageTypeOptLevelDB:
			storageType_ = datastorage::StorageType::LevelDB;
			break;
		case kStorageTypeOptRocksDB:
			storageType_ = datastorage::StorageType::RocksDB;
			break;
	}

	replicationEnabled_ = !opts.IsReplicationDisabled();

	std::vector<reindexer::fs::DirEntry> foundNs;
	const bool storageEnable = (path.length() > 0 && path != "/");
	if (storageEnable) {
		auto err = enableStorage(path);
		if (!err.ok()) {
			return err;
		}
		if (!opts.IsAllowEmbedderErrors()) {
			if (err = modelRegistry_->LoadErrors(); !err.ok()) {
				return err;
			}
		}
		if (fs::ReadDir(path, foundNs) < 0) {
			return Error(errParams, "Can't read database dir {}", path);
		}
	}

	Error err = initSystemNamespaces();
	if (!err.ok()) {
		return err;
	}

	if (storageEnable && opts.IsOpenNamespaces()) {
		boost::sort::pdqsort_branchless(foundNs.begin(), foundNs.end(), [](const fs::DirEntry& ld, const fs::DirEntry& rd) noexcept {
			return ld.internalFilesCount > rd.internalFilesCount;
		});
		const size_t maxLoadWorkers = ConcurrentNamespaceLoaders();
		std::unique_ptr<std::thread[]> thrs(new std::thread[maxLoadWorkers]);
		std::atomic_flag hasNsErrors = ATOMIC_FLAG_INIT;
		std::atomic<unsigned> nsIdx = {0};
		std::atomic<int64_t> maxNsVersion = -1;
		for (size_t i = 0; i < maxLoadWorkers; i++) {
			thrs[i] = std::thread([&] {
				for (unsigned idx = nsIdx.fetch_add(1, std::memory_order_relaxed); idx < foundNs.size();
					 idx = nsIdx.fetch_add(1, std::memory_order_relaxed)) {
					auto& de = foundNs[idx];
					if (de.isDir && validateObjectName(de.name, true)) {
						if (de.name[0] == kTmpNsPrefix) {
							const std::string tmpPath = fs::JoinPath(storagePath_, de.name);
							logFmt(LogWarning, "Dropping tmp namespace '{}'", de.name);
							if (fs::RmDirAll(tmpPath) < 0) {
								logFmt(LogWarning, "Failed to remove '{}' temporary namespace from filesystem, path: '{}'", de.name,
									   tmpPath);
								hasNsErrors.test_and_set(std::memory_order_relaxed);
							}
							continue;
						}
						RdxContext dummyCtx;
						auto status = openNamespace(de.name, IsDBInitCall_True, StorageOpts().Enabled(), {}, dummyCtx);
						if (status.ok()) {
							auto ns = getNamespace(de.name, dummyCtx);
							auto replState = ns->GetReplStateV2(dummyCtx);
							int64_t maxVer = maxNsVersion.load();
							int64_t ver = replState.nsVersion.Counter();
							do {
								if (replState.nsVersion.isEmpty() || ver <= maxVer) {
									break;
								}
							} while (!maxNsVersion.compare_exchange_strong(maxVer, ver));
						} else {
							logFmt(LogError, "Failed to open namespace '{}' - {}", de.name, status.what());
							hasNsErrors.test_and_set(std::memory_order_relaxed);
						}
					}
				}
			});
		}
		for (size_t i = 0; i < maxLoadWorkers; ++i) {
			thrs[i].join();
		}
		nsVersion_.UpdateCounter(maxNsVersion);

		if (!opts.IsAllowNamespaceErrors() && hasNsErrors.test_and_set(std::memory_order_relaxed)) {
			return Error(errNotValid, "Namespaces load error");
		}

		RdxContext dummyCtx;
		auto nss = getNamespaces(dummyCtx);
		for (auto& ns : nss) {
			const auto replState = ns.second->GetReplState(dummyCtx);
			if (replState.nsVersion.isEmpty()) {
				// Do not set version for the v3 follower namespaces to guarantee force sync for them
				if (!replState.wasV3ReplicatedNS) {
					const auto nsVersion = nsVersion_.GetNext();
					logFmt(LogTrace, "{}: Ns version was empty. Generating new one: {}", ns.first, nsVersion);
					ns.second->SetNsVersion(nsVersion, dummyCtx);
				} else {
					logFmt(LogTrace, "{}: Ns version was empty (namespaces was replicated in v3). Keeping empty value", ns.first);
				}
			}
		}

		logFmt(LogTrace, "{}: All of the namespaces were opened", storagePath_);
	}

	if (replicationEnabled_) {
		err = checkReplConf(opts);
		if (!err.ok()) {
			return err;
		}

		const auto replConfig = configProvider_.GetReplicationConfig();
		clusterManager_->Enable();
		clusterManager_->Configure(replConfig);
		// Is configured before the async replicator's start: the replicator with the role 'leader' claims only the local namespaces,
		// which are out of the cluster's config
		auto clusterConfig = clusterConfig_.get();
		if (clusterConfig) {
			clusterManager_->Configure(*clusterConfig);
		}

		clusterManager_->Configure(configProvider_.GetAsyncReplicationConfig());
		err = clusterManager_->IsExpectingAsyncReplStartup() ? clusterManager_->StartAsyncRepl() : errOK;
		if (!err.ok()) {
			return err;
		}

		if (!storagePath_.empty()) {
			for (auto& watcher : configWatchers_) {
				err = watcher.Enable();
				if (!err.ok()) {
					return err;
				}
			}
		}
		if (clusterConfig) {
			if (clusterManager_->IsExpectingClusterStartup()) {
				logFmt(LogTrace, "{}: ClusterManager was started after connect", storagePath_);
				err = clusterManager_->StartClusterRepl();
			}
			if (!err.ok()) {
				return err;
			}
		}
	}

	connected_.store(err.ok(), std::memory_order_release);
	return err;
}

embedding::PutSession ReindexerImpl::BeginPutEmbedder(std::string_view name, uint64_t contentLength, const RdxContext& ctx) noexcept {
	auto session = modelRegistry_->BeginPut(name, contentLength, ctx);
	if (session.IsActive()) {
		warnNodeLocalEmbedder("upload", name);
	}
	return session;
}

Error ReindexerImpl::DeleteEmbedder(std::string_view name, const RdxContext& ctx) noexcept {
	auto err = modelRegistry_->Delete(name, ctx);
	if (err.ok()) {
		warnNodeLocalEmbedder("deletion", name);
	}
	return err;
}

void ReindexerImpl::warnNodeLocalEmbedder(std::string_view operation, std::string_view name) const noexcept {
	try {
		std::string configured;
		const auto add = [&configured](std::string_view what) { configured.append(configured.empty() ? "" : ", ").append(what); };
		if (shardingConfig_) {
			add("sharding");
		}
		if (clusterConfig_) {
			add("a RAFT cluster");
		}
		if (configProvider_.GetAsyncReplicationConfig().role != cluster::AsyncReplConfigData::Role::None) {
			add("asynchronous replication");
		}
		if (!configured.empty()) {
			logFmt(LogWarning,
				   "Embedders: the {} of '{}' changes this node only. Embedders are not replicated, and this database has {} configured",
				   operation, name, configured);
		}
		// NOLINTBEGIN(bugprone-empty-catch)
	} catch (...) {
		// The warning only informs, so a failure to write it does not fail the operation.
	}
	// NOLINTEND(bugprone-empty-catch)
}

Error ReindexerImpl::GetEmbedders(std::vector<embedding::ModelStatus>& models) noexcept { return modelRegistry_->List(models); }

Error ReindexerImpl::AddNamespace(const NamespaceDef& nsDef, std::optional<NsReplicationOpts> replOpts, const RdxContext& rdxCtx) noexcept {
	try {
		const bool allowSpecialChars = false;
		if (!validateObjectName(nsDef.name, allowSpecialChars)) {
			return Error(errParams, "Namespace name '{}' contains invalid character. Only alphas, digits,'_' and '-' are allowed",
						 nsDef.name);
		}
		return addNamespace(nsDef, std::move(replOpts), nullptr, rdxCtx);
	} CATCH_AND_RETURN
}

Error ReindexerImpl::OpenNamespace(std::string_view name, const StorageOpts& storageOpts, const NsReplicationOpts& replOpts,
								   const RdxContext& ctx) noexcept {
	return openNamespace(name, IsDBInitCall_False, storageOpts, {replOpts}, ctx);
}

Error ReindexerImpl::DropNamespace(std::string_view nsName, const RdxContext& rdxCtx) {
	rdxCtx.WithNoWaitSync(!clusterManager_->NamespaceIsInClusterConfig(nsName));
	return closeNamespace(nsName, rdxCtx, true);
}

std::string ReindexerImpl::generateTemporaryNamespaceName(std::string_view baseName) {
	return fmt::format("@{}_tmp_{}", baseName, randStringAlph(kTmpNsPostfixLen));
}

Error ReindexerImpl::CreateTemporaryNamespace(std::string_view baseName, std::string& resultName, const StorageOpts& opts, lsn_t nsVersion,
											  const RdxContext& rdxCtx) noexcept {
	bool wasCreated = false;
	Error err;
	NamespaceDef tmpNsDef;
	try {
		tmpNsDef.storage = opts;
		tmpNsDef.storage.CreateIfMissing();
		if (err = checkReplicationToken(baseName, rdxCtx); !err.ok()) {
			return Error(err.code(), "Unable to create temporary namespace for '{}': {}", baseName, err.what());
		}
		if (resultName.empty()) {
			tmpNsDef.name = generateTemporaryNamespaceName(baseName);
			resultName = tmpNsDef.name;
		} else {
			tmpNsDef.name = resultName;
		}
		err = addNamespace(tmpNsDef, {NsReplicationOpts{{}, nsVersion}}, &wasCreated, rdxCtx);

	} catch (std::exception& e) {
		err = std::move(e);
	}
	if (!err.ok() && wasCreated) {
		logFmt(LogWarning, "Error on tmp namespace({}) creation: {}. Dropping namespace...", tmpNsDef.name, err.what());
		constexpr bool dropStorage = true;
		std::ignore = closeNamespace(tmpNsDef.name, rdxCtx, dropStorage);
	}
	return err;
}

Error ReindexerImpl::CloseNamespace(std::string_view nsName, const RdxContext& rdxCtx) {
	rdxCtx.WithNoWaitSync(!clusterManager_->NamespaceIsInClusterConfig(nsName));
	return closeNamespace(nsName, rdxCtx, false);
}

Error ReindexerImpl::closeNamespace(std::string_view nsName, const RdxContext& ctx, bool dropStorage) {
	Namespace::Ptr ns;
	Error err;
	try {
		auto nsCreationLock = nsLock_.CreationLock(nsName, ctx);
		ctx.WithNoWaitSync(true);  // Do not wait sync after nsCreationLock
		auto wlck = nsLock_.DataWLock(ctx, nsName);

		auto nsIt = namespaces_.find(nsName);
		if (nsIt == namespaces_.end()) {
			return Error(errNotFound, "Namespace '{}' does not exist", nsName);
		}
		if (isSystemNamespaceNameStrict(nsName)) {
			return Error(errLogic, "Can't delete system ns '{}'", nsName);
		}
		const bool isTemporary = isTmpNamespaceName(nsName);
		if (!isTemporary) {
			checkDBClusterRole(nsName, ctx, dropStorage);
		}

		// Keep the namespace alive until the map lock is released.
		ns = nsIt->second;
		if (dropStorage) {
			ns->DeleteStorage(ctx);
		} else {
			if (clusterManager_->NamespaceIsInClusterConfig(nsName)) {
				return Error(errLogic, "Unable to close cluster namespace without storage drop");
			}
			ns->CloseStorage(ctx);
		}

		namespaces_.erase(nsIt);

		// Unlock, when all storage and namespace map operations are done
		nsCreationLock.UnlockIfOwns();

		if (!isTemporary) {
			const auto replWard = ctx.BeforeSimpleState(Activity::WaitReplication);
			err = observers_.SendUpdate(
				{dropStorage ? updates::URType::DropNamespace : updates::URType::CloseNamespace, ns->GetName(RdxContext()), lsn_t(0, 0),
				 lsn_t(0, 0), ctx.EmitterServerId()},
				[&wlck] {
					assertrx(wlck.isClusterLck());
					wlck.unlock();
				},
				ctx);
			if (!err.ok()) {
				return err;
			}
		}
	} catch (std::exception& e) {
		err = std::move(e);
	}
	if (ns) {
		bgDeleter_.Add(ns->atomicLoadMainNs());
	}
	return err;
}

Error ReindexerImpl::openNamespace(std::string_view name, IsDBInitCall isDBInitCall, const StorageOpts& storageOpts,
								   std::optional<NsReplicationOpts> replOpts, const RdxContext& rdxCtx) noexcept {
	try {
		// Opening an existing RAFT namespace can bypass CreationLock, which waits for the whole DB to sync.
		// With an emitter, only this namespace needs to be ready before we enqueue EmptyUpdate.
		for (;;) {
			auto result = tryOpenNamespace(name, isDBInitCall, storageOpts, replOpts, rdxCtx);
			if (!result.err.ok() || result.waitForSync.empty()) {
				return std::move(result.err);
			}
			// Wait without holding either lock and repeat the lookup in case the namespace was dropped or replaced.
			clusterManager_->AwaitInitialSync(result.waitForSync, rdxCtx);
		}
	} catch (std::exception& err) {
		return Error{std::move(err)};
	}
}

ReindexerImpl::OpenNamespaceResult ReindexerImpl::tryOpenNamespace(std::string_view name, IsDBInitCall isDBInitCall,
																   const StorageOpts& storageOpts,
																   const std::optional<NsReplicationOpts>& replOpts,
																   const RdxContext& rdxCtx) noexcept {
	NsCreationLockerT::Locks nsCreationLock;  // In case of error this lock should be destroyed after Namespace pointer
	bool storageDirExisted = true;			  // Storage is not removed on error, until its absence is checked
	auto awaitReplication = [this, &rdxCtx, &nsCreationLock](const auto& nsIt, auto lock) -> OpenNamespaceResult {
		if (!rdxCtx.HasEmitterServer()) [[likely]] {
			return {};
		}
		if (rdxCtx.GetOriginLSN().isEmpty() && !isSystemNamespaceNameFastReplication(nsIt->first) &&
			clusterManager_->IsClusterNamespace(nsIt->first)) {
			NamespaceName nsName(nsIt->first);
			if (!clusterManager_->IsInitialSyncDone(nsName)) {
				return {.waitForSync = std::move(nsName)};
			}
			nsCreationLock.UnlockIfOwns();
			const auto replWard = rdxCtx.BeforeSimpleState(Activity::WaitReplication);
			return {.err = observers_.SendUpdate(
						{updates::URType::EmptyUpdate, std::move(nsName), rdxCtx.EmitterServerId()}, [&lock] { lock.unlock(); }, rdxCtx)};
		}
		// NOLINTNEXTLINE (performance-unnecessary-copy-initialization) Copy is required for safe access without nss map lock
		const Namespace::Ptr ownedNs = nsIt->second;
		lock.unlock();
		nsCreationLock.UnlockIfOwns();
		const auto replWard = rdxCtx.BeforeSimpleState(Activity::WaitReplication);
		return {.err = observers_.SendUpdate(UpdateRecord{updates::URType::EmptyUpdate, ownedNs->GetName(rdxCtx), rdxCtx.EmitterServerId()},
											 std::function<void()>(), rdxCtx)};
	};

	try {
		{
			auto rlck = nsLock_.RLock(rdxCtx);
			if (auto nsIt = namespaces_.find(name); nsIt != namespaces_.end() && nsIt->second) {
				return awaitReplication(nsIt, std::move(rlck));
			}
		}
		if (!isDBInitCall && !validateUserNsName(name)) {
			return {.err =
						Error(errParams, "Namespace name '{}' contains invalid character. Only alphas, digits,'_','-', are allowed", name)};
		}
		NamespaceDef nsDef(name, storageOpts);
		assertrx(clusterManager_);
		auto ns = std::make_shared<Namespace>(nsDef.name, replOpts.has_value() ? replOpts->tmStateToken : std::optional<int32_t>(),
											  *clusterManager_, bgDeleter_, observers_, embeddersCache_);

		rdxCtx.WithNoWaitSync(ns->IsSystem(rdxCtx) || !clusterManager_->NamespaceIsInClusterConfig(nsDef.name));

		// Do not use this lock on database initialization
		nsCreationLock = isDBInitCall ? NsCreationLockerT::Locks() : nsLock_.CreationLock(name, rdxCtx);
		rdxCtx.WithNoWaitSync(true);  // Do not wait sync after nsCreationLock

		storageDirExisted = storageDirExists(name);
		if (storageOpts.IsEnabled() && !storagePath_.empty()) {
			{
				auto rlck = nsLock_.RLock(rdxCtx);
				if (auto nsIt = namespaces_.find(name); nsIt != namespaces_.end() && nsIt->second) {
					return awaitReplication(nsIt, std::move(rlck));
				}
			}
			ns->EnableStorage(storagePath_, storageOpts, storageType_, rdxCtx);
			ns->OnConfigUpdated(configProvider_, rdxCtx);
			ns->LoadFromStorage(kStorageLoadingThreads, rdxCtx);
		} else {
			ns->OnConfigUpdated(configProvider_, rdxCtx);
		}
		const int64_t stateToken = ns->NewItem(rdxCtx).GetStateToken();
		{
			auto wlck = nsLock_.DataWLock(rdxCtx, name);

			if (auto nsIt = namespaces_.find(name); nsIt != namespaces_.end() && nsIt->second) {
				return awaitReplication(nsIt, std::move(wlck));
			}

			checkDBClusterRole(name, rdxCtx, !*isDBInitCall);
			const lsn_t version = setNsVersion(ns, replOpts, rdxCtx);
			setReplicatedNsClusterStatus(*ns, rdxCtx);

			auto [nsIt, inserted] = namespaces_.insert({nsDef.name, std::move(ns)});
			(void)inserted;
			// Unlock, when all storage and namespace map operations are done
			nsCreationLock.UnlockIfOwns();

			const auto replWard = rdxCtx.BeforeSimpleState(Activity::WaitReplication);
			auto err = observers_.SendUpdate(
				{updates::URType::AddNamespace, nsIt.value()->GetName(RdxContext()), version, rdxCtx.EmitterServerId(), std::move(nsDef),
				 stateToken},
				[&wlck] {
					assertrx(wlck.isClusterLck());
					wlck.unlock();
				},
				rdxCtx);
			if (!err.ok()) {
				throw err;
			}
		}
	} catch (std::exception& err) {
		if (nsCreationLock.OwnsLock() && !storageDirExisted) {
			removeCreatedStorage(name);
		}
		return {.err = Error{std::move(err)}};
	}

	return {};
}

Error ReindexerImpl::TruncateNamespace(std::string_view nsName, const RdxContext& rdxCtx) {
	Error err;
	try {
		auto ns = getNamespace(nsName, rdxCtx);
		ns->Truncate(rdxCtx);
	} catch (const Error& e) {
		err = e;
	}
	if (rdxCtx.Compl()) {
		rdxCtx.Compl()(err);
	}
	return err;
}

Error ReindexerImpl::RenameNamespace(std::string_view srcNsName, const std::string& dstNsName, const RdxContext& rdxCtx) {
	try {
		{
			auto rlck = nsLock_.RLock(rdxCtx);
			auto srcIt = namespaces_.find(srcNsName);
			if (srcIt == namespaces_.end()) {
				return Error(errParams, "Namespace '{}' doesn't exist", srcNsName);
			}
			Namespace::Ptr srcNs = srcIt->second;
			assertrx(srcNs != nullptr);

			if (srcNs->IsTemporary(rdxCtx) && rdxCtx.GetOriginLSN().isEmpty()) {
				return Error(errParams, "Can't rename temporary namespace '{}'", srcNsName);
			}
		}
		return renameNamespace(srcNsName, dstNsName, !rdxCtx.GetOriginLSN().isEmpty(), false, rdxCtx);
	} catch (std::exception& e) {
		return e;
	}
}

Error ReindexerImpl::SetTagsMatcher(std::string_view nsName, TagsMatcher&& tm, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::SetTagsMatcher>(nsName, ctx, std::move(tm));
}

void ReindexerImpl::ShutdownCluster() { clusterManager_->Stop(true); }

bool ReindexerImpl::NamespaceIsInClusterConfig(std::string_view nsName) {
	return clusterManager_ && clusterManager_->NamespaceIsInClusterConfig(nsName);
}

Error ReindexerImpl::SubscribeUpdates(IEventsObserver& observer, EventSubscriberConfig&& cfg) {
	return observers_.AddOrUpdate(observer, std::move(cfg));
}

Error ReindexerImpl::UnsubscribeUpdates(IEventsObserver& observer) { return observers_.Remove(observer); }

// TODO: #2730 Follow-up: split the rest of the method. Only the leadership loss handling is extracted for now to keep the diff small
Error ReindexerImpl::renameNamespace(std::string_view srcNsName, const std::string& dstNsName, bool fromReplication, bool skipResync,
									 const RdxContext& rdxCtx) {
	Namespace::Ptr dstNs, srcNs;
	try {
		if (std::string_view(dstNsName) == srcNsName) {
			return {};
		}
		if (isSystemNamespaceNameStrict(srcNsName)) {
			return Error(errParams, "Can't rename system namespace ({})", srcNsName);
		}
		if (dstNsName.empty()) {
			return Error(errParams, "Can't rename namespace to empty name");
		}
		if (!validateUserNsName(dstNsName)) {
			return Error(errParams, "Namespace name '{}' contains invalid character. Only alphas, digits,'_','-', are allowed", dstNsName);
		}

		{
			// Perform namespace flushes to minimize chances of the flush under lock
			auto rlock = nsLock_.RLock(rdxCtx);
			auto srcIt = namespaces_.find(srcNsName);
			srcNs = (srcIt != namespaces_.end()) ? srcIt->second : Namespace::Ptr();
			auto dstIt = namespaces_.find(dstNsName);
			dstNs = (dstIt != namespaces_.end()) ? dstIt->second : Namespace::Ptr();
			rlock.unlock();

			auto flushNs = [&rdxCtx, &srcNsName, &dstNsName](Namespace::Ptr& targetNs, std::string_view targetNsName) {
				if (targetNs) {
					auto nsPtr = targetNs->awaitMainNs(rdxCtx);
					logFmt(LogInfo, "[rename] Performing '{}' storage flush before namespace renaming ('{}' -> '{}')...", targetNsName,
						   srcNsName, dstNsName);
					auto err = nsPtr->FlushStorage(rdxCtx);
					logFmt(LogInfo, "[rename] Flush done for '{}'", targetNsName);
					if (!err.ok()) {
						throw Error(err.code(), "Unable to flush storage before rename: {}", err.what());
					}
					targetNs.reset();
				}
			};
			flushNs(srcNs, srcNsName);
			flushNs(dstNs, dstNsName);
		}

		rdxCtx.WithNoWaitSync(fromReplication);

		auto nsCreationLock = nsLock_.CreationLock(srcNsName, dstNsName, rdxCtx);
		rdxCtx.WithNoWaitSync(true);  // Do not wait sync after nsCreationLock
		//   Using wlock here to relock it later ignoring the context's timeout. It's slower, but that does not matter in the rename context
		auto wlck = nsLock_.DataWLock(rdxCtx, srcNsName);

		constexpr bool requireInitialSync = false;
		checkDBClusterRole(srcNsName, rdxCtx, requireInitialSync);

		auto srcIt = namespaces_.find(srcNsName);
		if (srcIt == namespaces_.end()) {
			return Error(errParams, "Namespace '{}' doesn't exist", srcNsName);
		}
		srcNs = srcIt->second;
		assertrx(srcNs != nullptr);

		const bool isTemporary = isTmpNamespaceName(srcNsName);
		if (!isTemporary &&
			(clusterManager_->NamesapceIsInReplicationConfig(srcNsName) || clusterManager_->NamesapceIsInReplicationConfig(dstNsName))) {
			return Error(errParams, "Unable to rename namespace: rename replication is not supported");
		}

		auto dstIt = namespaces_.find(dstNsName);
		auto needWalUpdate = !isTemporary;
		if (dstIt != namespaces_.end()) {
			dstNs = dstIt->second;
			assertrx(dstNs != nullptr);
		}

		Error replicationError;
		std::function<void(std::function<void()>)> replicateCb;
		if (needWalUpdate) {
			replicateCb = [this, &srcNsName, &dstNsName, &rdxCtx,
						   &replicationError /*, &wlck*/](const std::function<void()>& /*unlockCb*/) noexcept {
				try {
					// TODO: Implement rename replication
					//					auto err = clusterManager_->Replicate(
					//						{UpdateRecord::Type::RenameNamespace, std::string(srcNsName), lsn_t(0, 0),
					// rdxCtx.emitterServerId_,
					// dstNsName},
					//						[&lock, &unlockCb] {
					//							unlockCb();
					//							lock.unlock();
					//						},
					//						rdxCtx);
					//					if (!err.ok()) {
					//						throw err;
					//					}

					// Temporary solution. Don't replicate rename command, but still sending rename event
					observers_.SendAsyncEventOnly({updates::URType::RenameNamespace, NamespaceName(srcNsName), lsn_t(0, 0), lsn_t(0, 0),
												   rdxCtx.EmitterServerId(), dstNsName});
				} catch (std::exception& e) {
					replicationError = std::move(e);
				}
			};
		}
		try {
			wlck.unlock();

			if (dstNs) {
				srcNs->Rename(dstNs, storagePath_, replicateCb, rdxCtx);
			} else {
				srcNs->Rename(dstNsName, storagePath_, replicateCb, rdxCtx);
			}

			Error leadershipError;
			try {
				// Can not cancel here
				wlck.lock(ignore_cancel_ctx{});

				/// We store namespace name in 2 places with different synchronization: in namespace itself and in namespaces map.
				/// So, there are 2 possible inconsistencies in general:
				///
				/// 1) User got namespace from map by it's old name, but namespaces has new name inside of it. With current synchronization
				/// scheme, there no ways to avoid this scenario (user may hold namespace pointer any time long). We will just throw an
				/// exception from query, if names do not match.
				///
				/// 2) User got namespace from map by it's new name, but namespace still has old name inside of it. This type of
				/// inconsistency may appear during replication's force syncs, where temporary namespace becomes regular namespace. And
				/// also type 2 inconsistency may be avoided with current rename logic.
				namespaces_.erase(srcNsName);
				if (isTemporary && rdxCtx.IsClusterTargetReplication() && !clusterManager_->IsInitialSyncDone()) {
					leadershipError = handleLeadershipLossOnRename(srcNsName, dstNsName, srcNs, dstNs, rdxCtx);
				} else {
					namespaces_[dstNsName] = std::move(srcNs);
				}
			} catch (...) {
				std::abort();  // No way to handle exception here
			}
			if (isTemporary && !skipResync) {
				// Replication threads look the namespace up by name, so the resync is queued after its publication. Its writers look it up
				// too, so the map's lock keeps their updates behind the resync
				try {
					const auto replWard = rdxCtx.BeforeSimpleState(Activity::WaitReplication);
					replicationError = observers_.SendAsyncUpdate({updates::URType::ResyncNamespaceGeneric, NamespaceName(dstNsName),
																   lsn_t(0, 0), lsn_t(0, 0), rdxCtx.EmitterServerId()},
																  rdxCtx);
				} catch (std::exception& e) {
					replicationError = std::move(e);
				}
			}
			if (!leadershipError.ok()) {
				return leadershipError;
			}
			// Special handling for replication errors - local rename has to be finished anyway
			if (!replicationError.ok()) {
				return replicationError;
			}
		} catch (...) {
			try {
				const RdxContext dummyCtx;
				auto actualSrcName = srcNs->GetName(dummyCtx);
				auto actualDstName = dstNs ? dstNs->GetName(dummyCtx) : NamespaceName();
				// If namespace name was changed - move it to the correct place in the map
				if (iequals(actualSrcName, dstNsName)) {
					if (!wlck.owns_lock()) {
						// Can not cancel here
						wlck.lock(ignore_cancel_ctx{});
					}

					if (!actualDstName.empty() && iequals(actualDstName, dstNsName)) {
						namespaces_[dstNsName] = std::move(dstNs);
					} else {
						namespaces_.erase(dstNsName);
					}
					namespaces_[std::string(actualSrcName)] = std::move(srcNs);
				}
			} catch (...) {
				std::abort();  // No way to handle exception here
			}
			throw;
		}
	} catch (std::exception& err) {
		return err;
	}
	return {};
}

// Is called under 'nsLock_', the lock of the namespaces map: the role switch changes the node's role under it too and may not reach
// the namespace, published after that. The existing namespace is not dropped, so its readers never see it missing
Error ReindexerImpl::handleLeadershipLossOnRename(std::string_view srcNsName, const std::string& dstNsName, const Namespace::Ptr& srcNs,
												  const Namespace::Ptr& dstNs, const RdxContext& ctx) noexcept {
	Error err(errWrongReplicationData,
			  "Can't rename ns '{}' to '{}' from the primary cluster: node is not a synchronized RAFT leader anymore", srcNsName,
			  dstNsName);
	// The request's deadline may be expired already
	const RdxDeadlineContext localCtx(kLocalCallsTimeout);
	if (dstNs) {
		// The rename's creation lock keeps the destination's entry in the map
		const auto dstIt = namespaces_.find(dstNsName);
		assertrx(dstIt != namespaces_.end());
		dstIt.value() = srcNs;
		if (clusterManager_->NamespaceIsInClusterConfig(dstNsName)) {
			logFmt(LogWarning, "[rename] {}. Setting the node's role to the namespace", err.what());
			try {
				srcNs->SetClusterOperationStatus(ClusterRoleStatus(clusterStatus_), ctx.WithCancelCtx(localCtx));
			} catch (std::exception& e) {
				logFmt(LogError, "[rename] Unable to set the role of '{}': {}", dstNsName, e.what());
			}
		}
	} else {
		logFmt(LogWarning, "[rename] {}. Dropping the namespace", err.what());
		try {
			srcNs->DeleteStorage(ctx.WithCancelCtx(localCtx));
		} catch (std::exception& e) {
			logFmt(LogError, "[rename] Unable to drop the storage of '{}': {}", dstNsName, e.what());
		}
		bgDeleter_.Add(srcNs->atomicLoadMainNs());
	}
	return err;
}

Error ReindexerImpl::readClusterConfigFile() {
	auto path = fs::JoinPath(storagePath_, kClusterConfFilename);
	std::string content;
	auto res = fs::ReadFile(path, content);
	if (res < 0) {
		return Error();
	}
	cluster::ClusterConfigData conf;
	Error err = conf.FromYAML(content);
	if (err.ok()) {
		std::unique_ptr<cluster::ClusterConfigData> confPtr(new cluster::ClusterConfigData(std::move(conf)));
		if (clusterConfig_.compare_exchange_strong(nullptr, confPtr.get())) {
			confPtr.release();	// NOLINT(bugprone-unused-return-value) Moved to clusterConfig_ ptr
			clusterManager_->Configure(*clusterConfig_);
		}
	} else {
		logFmt(LogError, "Error parsing cluster config YML: {}", err.what());
	}
	return err;
}

Error ReindexerImpl::readShardingConfigFile() {
	auto path = fs::JoinPath(storagePath_, kShardingConfFilename);
	std::string content;
	auto res = fs::ReadFile(path, content);
	if (res < 0) {
		return Error();
	}
	cluster::ShardingConfig conf;
	Error err = conf.FromYAML(content);
	if (err.ok()) {
		shardingConfig_.Set(std::move(conf));
	} else {
		logFmt(LogError, "Error parsing sharding config YML: {}", err.what());
	}
	return err;
}

void ReindexerImpl::saveNewShardingConfigFile(const cluster::ShardingConfig& config) const {
	auto path = fs::JoinPath(storagePath_, kShardingConfFilename);

	auto res = fs::WriteFile(path, config.GetYAML());
	if (res < 0) {
		throw Error(errParams, "Error during saving sharding config candidate file. Returned with code: {}", res);
	}
}

// Server IDs are unique inside the cluster only, so the primary cluster's requests are told apart by the flag
static bool isFromOwnRaftLeader(const ClusterRoleStatus& dbStatus, const RdxContext& ctx) noexcept {
	const lsn_t originLsn = ctx.GetOriginLSN();
	return (dbStatus.role == ClusterOperationStatus::Role::ClusterReplica) && !originLsn.isEmpty() && !ctx.IsClusterTargetReplication() &&
		   (originLsn.Server() == dbStatus.leaderId);
}

void ReindexerImpl::checkDBClusterRole(std::string_view nsName, const RdxContext& ctx, bool requireInitialSync) const {
	if (!clusterManager_->NamespaceIsInClusterConfig(nsName)) {
		if (ctx.IsClusterTargetReplication()) {
			const std::string_view baseName = demangleTmpNamespaceName(nsName);
			if (!clusterManager_->NamespaceIsInClusterConfig(baseName)) [[unlikely]] {
				cluster::throwNotInSecondaryRaftConfig(baseName);
			}
		}
		return;
	}

	const lsn_t originLsn = ctx.GetOriginLSN();
	switch (clusterStatus_.role) {
		case ClusterOperationStatus::Role::None:
			if (originLsn.isEmpty()) {
				// Leadership may have changed since CreationLock checked the initial sync.
				if (requireInitialSync && !clusterManager_->IsInitialSyncDone()) [[unlikely]] {
					throw Error(errUpdateReplication, "Can't modify namespace '{}': node is not a synchronized RAFT leader", nsName);
				}
				// Namespaces, replicated from the primary cluster, are protected from the users by NamespaceImpl::checkClusterRole.
				// The user may create a new namespace, the primary cluster overwrites it on the names conflict
				break;
			}
			if (!ctx.IsClusterTargetReplication()) [[unlikely]] {
				throw Error(errWrongReplicationData, "Can't modify database with 'None' replication status from node {}",
							originLsn.Server());
			}
			if (!clusterManager_->IsInitialSyncDone()) [[unlikely]] {
				throw Error(errWrongReplicationData,
							"Can't modify database from the primary cluster: node is not a synchronized RAFT leader");
			}
			break;
		case ClusterOperationStatus::Role::SimpleReplica:
			assertrx(false);  // This role is unavailable for database
			break;
		case ClusterOperationStatus::Role::ClusterReplica:
			if (!isFromOwnRaftLeader(clusterStatus_, ctx)) [[unlikely]] {
				throw Error(errWrongReplicationData, "Can't modify cluster database replica with incorrect origin LSN: ({}) (s1:{} s2:{})",
							originLsn, originLsn.Server(), clusterStatus_.leaderId);
			}
			break;
	}
}

Error ReindexerImpl::checkReplicationToken(std::string_view nsName, const RdxContext& ctx) const noexcept {
	try {
		// Lock-free conditions go first, so the other requests do not take the lock
		if (!ctx.GetOriginLSN().isEmpty() && !ctx.IsClusterTargetReplication() &&
			clusterManager_->NamespaceIsInClusterConfig(demangleTmpNamespaceName(nsName))) {
			ClusterRoleStatus dbStatus;
			{
				auto rlck = nsLock_.RLock(ctx);
				dbStatus = clusterStatus_;
			}
			if (isFromOwnRaftLeader(dbStatus, ctx)) {
				return {};
			}
		}
		return configProvider_.CheckAsyncReplicationToken(nsName, ctx.LeaderReplicationToken());
	} CATCH_AND_RETURN
}

void ReindexerImpl::setReplicatedNsClusterStatus(Namespace& ns, const RdxContext& ctx) {
	if (ctx.GetOriginLSN().isEmpty()) {
		return;
	}
	if (ctx.IsClusterTargetReplication()) {
		ns.SetIsPrimary(IsPrimary_False, ctx);
	} else {
		// TODO: It may be a simple replica
		ns.SetClusterOperationStatus(
			ClusterRoleStatus{.leaderId = ctx.GetOriginLSN().Server(), .role = ClusterRoleStatus::Role::ClusterReplica}, ctx);
	}
}

void ReindexerImpl::setClusterOperationStatus(ClusterRoleStatus&& status, const RdxContext& ctx) {
	auto wlck = nsLock_.SimpleWLock(ctx);
	clusterStatus_ = std::move(status);
}

static bool isConfigItemOfType(std::string_view nsName, const Item& item, std::string_view type) {
	if (!iequals(nsName, kConfigNamespace) || !item.Status().ok()) {
		return false;
	}
	const VariantArray itemType = item["type"];
	return itemType.size() == 1 && itemType[0].Type().Is<KeyValueType::String>() && std::string_view(itemType[0]) == type;
}

static bool isConfigChange(std::string_view nsName, const Item& item) noexcept {
	return item.GetID().IsValid() && iequals(nsName, kConfigNamespace);
}

template <bool needUpdateSystemNs, typename MemFnType, MemFnType Namespace::* MemFn, typename Arg, typename... Args>
Error ReindexerImpl::applyNsFunction(std::string_view nsName, const RdxContext& rdxCtx, Arg arg, Args&&... args) {
	Error err;
	try {
		const auto modifyItem = [&] {
			auto ns = getNamespace(nsName, rdxCtx);
			(*ns.*MemFn)(arg, std::forward<Args>(args)..., rdxCtx);
		};
		if (isConfigItemOfType(nsName, arg, kAsyncReplicationConfigType)) {
			AsyncReplConfigManager::Lock lock(asyncReplConfig_, rdxCtx);
			modifyItem();
			if constexpr (needUpdateSystemNs) {
				asyncReplConfig_.ApplyConfigItem(arg, rdxCtx);
			}
		} else {
			modifyItem();
			if constexpr (needUpdateSystemNs) {
				if (isSystemNamespaceNameFast(nsName)) [[unlikely]] {
					updateToSystemNamespace(nsName, arg, rdxCtx);
				}
			}
		}
		if constexpr (needUpdateSystemNs) {
			if (isConfigChange(nsName, arg)) [[unlikely]] {
				configProvider_.ThrowIfConfigParseErrors();
			}
		}
	} catch (std::exception& e) {
		err = std::move(e);
	}
	if (rdxCtx.Compl()) {
		rdxCtx.Compl()(err);
	}
	return err;
}

template <typename>
struct IsVoidReturn;

template <typename R, typename... Args>
struct [[nodiscard]] IsVoidReturn<R (Namespace::*)(Args...)> : public std::false_type {};

template <typename... Args>
struct [[nodiscard]] IsVoidReturn<void (Namespace::*)(Args...)> : public std::true_type {};

template <auto MemFn, typename Arg, typename... Args>
Error ReindexerImpl::applyNsFunction(std::string_view nsName, const RdxContext& rdxCtx, Arg&& arg, Args&&... args) {
	Error err;
	try {
		auto ns = getNamespace(nsName, rdxCtx);
		if constexpr (IsVoidReturn<decltype(MemFn)>::value) {
			(*ns.*MemFn)(std::forward<Arg>(arg), std::forward<Args>(args)..., rdxCtx);
		} else {
			arg = (*ns.*MemFn)(std::forward<Args>(args)..., rdxCtx);
		}
	} catch (const Error& e) {
		err = e;
	}
	if (rdxCtx.Compl()) {
		rdxCtx.Compl()(err);
	}
	return err;
}

#define APPLY_NS_FUNCTION1(needUpdateSys, memFn, arg) \
	return applyNsFunction<needUpdateSys, void(decltype(arg), const RdxContext&), &Namespace::memFn, decltype(arg)>(nsName, ctx, arg)

#define APPLY_NS_FUNCTION2(needUpdateSys, memFn, arg1, arg2)                                                                          \
	return applyNsFunction<needUpdateSys, void(decltype(arg1), decltype(arg2), const RdxContext&), &Namespace::memFn, decltype(arg1), \
						   decltype(arg2)>(nsName, ctx, arg1, arg2)

Error ReindexerImpl::Insert(std::string_view nsName, Item& item, const RdxContext& ctx) { APPLY_NS_FUNCTION1(true, Insert, item); }

Error ReindexerImpl::insertDontUpdateSystemNS(std::string_view nsName, Item& item, const RdxContext& ctx) {
	APPLY_NS_FUNCTION1(false, Insert, item);
}

Error ReindexerImpl::Insert(std::string_view nsName, Item& item, LocalQueryResults& qr, const RdxContext& ctx) {
	APPLY_NS_FUNCTION2(true, Insert, item, qr);
}

Error ReindexerImpl::Update(std::string_view nsName, Item& item, const RdxContext& ctx) { APPLY_NS_FUNCTION1(true, Update, item); }

Error ReindexerImpl::Update(std::string_view nsName, Item& item, LocalQueryResults& qr, const RdxContext& ctx) {
	APPLY_NS_FUNCTION2(true, Update, item, qr);
}

static void securityCheck(ConstQueryImpl query, const RdxContext& rdxCtx) {
	if (!iequals(query.NsName(), kConfigNamespace) || !rdxCtx.NeedMaskingDSN()) {
		return;
	}

	auto generateProtectedPaths = [] {
		std::vector<std::string> paths;
		const auto asyncNodesPath = fmt::format("{}.{}", kAsyncReplicationCfgName, kAsyncReplicationNodesCfgName);
		paths.emplace_back(kAsyncReplicationCfgName);
		paths.emplace_back(asyncNodesPath);
		paths.emplace_back(fmt::format("{}.{}", asyncNodesPath, kAsyncReplicationDSNCfgName));
		paths.emplace_back(fmt::format("{}.{}", asyncNodesPath, kAsyncReplicationDSNsCfgName));
		paths.emplace_back(kShardingCfgName);
		paths.emplace_back(fmt::format("{}.{}", paths.back(), kShardingShardsCfgName));
		paths.emplace_back(fmt::format("{}.{}", paths.back(), kShardingDSNsCfgName));
		return paths;
	};
	const static auto kProtectedPaths = generateProtectedPaths();

	static constexpr auto errMsg = "Requests to system namespaces with filtering conditions by DSN-fields are prohibited for your role";
	const auto checkField = [](std::string_view field) {
		if (std::ranges::find(kProtectedPaths, field) != kProtectedPaths.cend()) {
			throw Error(errForbidden, errMsg);
		}
	};
	const auto checkExpression = [&checkField](const expressions::ArithmeticExpression& expression) {
		for (const std::string_view field : expression.Ast().ReferencedFields()) {
			checkField(field);
		}
	};
	query.Entries().VisitForEach([](const KnnRawSelectResult&) { throw_as_assert; },
								 Skip<QueryEntriesBracket, JoinQueryEntry, AlwaysFalse, AlwaysTrue, SubQueryEntry, KnnQueryEntry,
									  MultiDistinctQueryEntry, QueryFunctionEntry>{},
								 [&](const QueryArithmeticEntry& qe) {
									 switch (qe.GetLeftKind()) {
										 case QueryArithmeticEntry::LeftKind::Field:
											 checkField(qe.LeftField().FieldName());
											 break;
										 case QueryArithmeticEntry::LeftKind::Arithmetic:
											 checkExpression(qe.LeftExpr());
											 break;
										 case QueryArithmeticEntry::LeftKind::Values:
											 break;
									 }
									 switch (qe.GetRightKind()) {
										 case QueryArithmeticEntry::RightKind::Values:
											 break;
										 case QueryArithmeticEntry::RightKind::Field:
											 checkField(qe.RightField().FieldName());
											 break;
										 case QueryArithmeticEntry::RightKind::Arithmetic:
											 checkExpression(qe.RightExpr());
											 break;
									 }
								 },
								 [](const concepts::OneOf<QueryEntry, SubQueryFieldEntry> auto& qe) {
									 if (std::ranges::find(kProtectedPaths, qe.FieldName()) != kProtectedPaths.cend()) {
										 throw Error(errForbidden, errMsg);
									 }
								 },
								 [&](const SubQueryArithmeticEntry& sqe) { checkExpression(sqe.Expression()); },
								 [](const SubQueryFunctionEntry& sqe) {
									 for (size_t i = 0; i < sqe.Fields(); ++i) {
										 if (std::ranges::find(kProtectedPaths, sqe.FieldData(i).FieldName()) != kProtectedPaths.cend()) {
											 throw Error(errForbidden, errMsg);
										 }
									 }
								 },
								 [](const BetweenFieldsQueryEntry& qe) {
									 if (std::ranges::find(kProtectedPaths, qe.LeftFieldName()) != kProtectedPaths.cend() ||
										 std::ranges::find(kProtectedPaths, qe.RightFieldName()) != kProtectedPaths.cend()) {
										 throw Error(errForbidden, errMsg);
									 }
								 });
}

template <QueryType TP>
Error ReindexerImpl::modifyQ(ConstQueryImpl query, LocalQueryResults& result, const RdxContext& rdxCtx,
							 void (NamespaceImpl::*fn)(LocalQueryResults&, UpdatesContainer&, ConstQueryImpl, const NsContext&,
													   const functions::PrecomputedValues&)) {
	try {
		securityCheck(query, rdxCtx);
		const auto& nsName = query.NsName();
		const auto modifyItems = [&] {
			Namespace::Ptr mainNs = getNamespace(nsName, rdxCtx);
			query.VerifyForUpdate();
			functions::PrecomputedValues precomputedValues;
			std::optional<Query> queryCopy = embedQuery(query, rdxCtx, precomputedValues);

			const bool isWalQuery = query.IsWALQuery();
			auto mainNsImpl = isWalQuery ? mainNs->awaitMainNs(rdxCtx) : mainNs->getMainNs();
			PerfStatCalculatorMT calc(mainNsImpl->updatePerfCounter_, mainNsImpl->enablePerfCounters_);

			auto params = configProvider_.GetUpdDelLoggingParams();
			const bool isEnabled = params.thresholdUs >= 0 && !isSystemNamespaceNameFast(nsName);
			QueryStatCalculator statCalculator = QueryStatCalculator(long_actions::MakeLogger<TP>(*query, std::move(params)), isEnabled);
			std::pair<NamespaceImpl::Locker::WLockT, NamespaceImpl::Ptr> unlockData;

			{
				ConstQueryImpl q = queryCopy ? Impl(*queryCopy) : query;
				RxSelector::NsLockerW locks(rdxCtx);
				locks.Add(nsName, std::move(mainNs), true);
				// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
				q.WalkNested(false, false, true, [this, &locks, &rdxCtx](ConstQueryImpl q) {
					const std::string& nestedNs = q.NsName();
					auto nsWrp = getNamespace(nestedNs, rdxCtx);
					locks.Add(nestedNs, std::move(nsWrp), false);
				});
				locks.Lock(statCalculator);
				FloatVectorsHolderMap* fvHolder = (TP == QueryType::QueryDelete) ? &result.GetFloatVectorsHolder() : nullptr;
				RxSelector::DoPreSelectForUpdateDelete(q, queryCopy, result, locks, fvHolder, rdxCtx);

				unlockData = locks.ExtractWLock();
			}

			UpdatesContainer pendedRepl;
			Error storageError;
			NsContext nsCtx{rdxCtx, storageError};

			ConstQueryImpl q = queryCopy ? Impl(*queryCopy) : query;
			(*(unlockData.second).*fn)(result, pendedRepl, q, nsCtx, precomputedValues);
			unlockData.second->replicate(std::move(pendedRepl), std::move(unlockData.first), true, std::move(statCalculator), nsCtx);
		};
		bool configChanged = false;
		if (iequals(nsName, kConfigNamespace)) {
			std::vector<Item> actions;
			{
				AsyncReplConfigManager::Lock lock(asyncReplConfig_, rdxCtx);
				modifyItems();
				for (auto& it : result) {
					auto item = it.GetItem(false);
					if (isConfigItemOfType(nsName, item, kActionConfigType)) {
						if constexpr (TP != QueryType::QueryDelete) {
							actions.emplace_back(std::move(item));
						}
						continue;
					}
					if (isConfigItemOfType(nsName, item, kAsyncReplicationConfigType)) {
						asyncReplConfig_.ApplyConfigItem(item, rdxCtx);
					} else {
						updateToSystemNamespace(nsName, item, rdxCtx);
					}
					configChanged |= isConfigChange(nsName, item);
				}
			}
			// Run actions outside the query lock: their initial sync may need this lock
			for (auto& item : actions) {
				updateToSystemNamespace(nsName, item, rdxCtx);
				configChanged |= isConfigChange(nsName, item);
			}
		} else {
			modifyItems();
			if (isSystemNamespaceNameFast(nsName)) {
				for (auto& it : result) {
					auto item = it.GetItem(false);
					updateToSystemNamespace(nsName, item, rdxCtx);
				}
			}
		}
		if (rdxCtx.NeedMaskingDSN()) {
			maskingAsyncConfig(result);
		}
		if (configChanged) [[unlikely]] {
			configProvider_.ThrowIfConfigParseErrors();
		}
	} catch (const Error& err) {
		return err;
	} catch (const std::exception& ex) {
		return {errLogic, ex.what()};
	}
	return Error{};
}

Error ReindexerImpl::Update(ConstQueryImpl query, LocalQueryResults& result, const RdxContext& rdxCtx) {
	return modifyQ<QueryType::QueryUpdate>(query, result, rdxCtx, &NamespaceImpl::doUpdate);
}

Error ReindexerImpl::Upsert(std::string_view nsName, Item& item, const RdxContext& ctx) { APPLY_NS_FUNCTION1(true, Upsert, item); }

Error ReindexerImpl::Upsert(std::string_view nsName, Item& item, LocalQueryResults& qr, const RdxContext& ctx) {
	APPLY_NS_FUNCTION2(true, Upsert, item, qr);
}

Item ReindexerImpl::NewItem(std::string_view nsName, const RdxContext& rdxCtx) {
	try {
		auto ns = getNamespace(nsName, rdxCtx);
		auto item = ns->NewItem(rdxCtx);
		item.impl_->SetNamespace(ns);
		return item;
	} catch (const Error& err) {
		return Item(err);
	}
}
LocalTransaction ReindexerImpl::NewTransaction(std::string_view _namespace, const RdxContext& rdxCtx) {
	try {
		return getNamespace(_namespace, rdxCtx)->NewTransaction(rdxCtx);
	} catch (const Error& err) {
		return LocalTransaction(err);
	}
}

Error ReindexerImpl::CommitTransaction(LocalTransaction& tr, LocalQueryResults& result, const RdxContext& rdxCtx) {
	Error err;
	try {
		getNamespace(tr.GetNsName(), rdxCtx)->CommitTransaction(tr, result, NsContext{rdxCtx});
	} catch (const Error& e) {
		err = e;
	}

	return err;
}

static Error checkMetaKey(std::string_view nsName, std::string_view key) noexcept {
	if (isReservedSystemMetaKey(nsName, key)) [[unlikely]] {
		return Error(errForbidden, "Meta key '{}' of the system namespace is reserved", key);
	}
	return {};
}

Error ReindexerImpl::GetMeta(std::string_view nsName, const std::string& key, std::string& data, const RdxContext& ctx) {
	if (auto err = checkMetaKey(nsName, key); !err.ok()) {
		return err;
	}
	return applyNsFunction<&Namespace::GetMeta>(nsName, ctx, data, key);
}

Error ReindexerImpl::PutMeta(std::string_view nsName, const std::string& key, std::string_view data, const RdxContext& ctx) {
	if (auto err = checkMetaKey(nsName, key); !err.ok()) {
		return err;
	}
	return applyNsFunction<&Namespace::PutMeta>(nsName, ctx, key, data);
}

Error ReindexerImpl::EnumMeta(std::string_view nsName, std::vector<std::string>& keys, const RdxContext& ctx) {
	auto err = applyNsFunction<&Namespace::EnumMeta>(nsName, ctx, keys);
	std::erase_if(keys, [nsName](std::string_view key) { return isReservedSystemMetaKey(nsName, key); });
	return err;
}

Error ReindexerImpl::DeleteMeta(std::string_view nsName, const std::string& key, const RdxContext& ctx) {
	if (auto err = checkMetaKey(nsName, key); !err.ok()) {
		return err;
	}
	return applyNsFunction<&Namespace::DeleteMeta>(nsName, ctx, key);
}

Error ReindexerImpl::Delete(std::string_view nsName, Item& item, const RdxContext& ctx) { APPLY_NS_FUNCTION1(false, Delete, item); }

Error ReindexerImpl::Delete(std::string_view nsName, Item& item, LocalQueryResults& qr, const RdxContext& ctx) {
	APPLY_NS_FUNCTION2(false, Delete, item, qr);
}

Error ReindexerImpl::Delete(ConstQueryImpl query, LocalQueryResults& result, const RdxContext& rdxCtx) {
	return modifyQ<QueryType::QueryDelete>(query, result, rdxCtx, &NamespaceImpl::doDelete);
}

Error ReindexerImpl::Select(ConstQueryImpl q, LocalQueryResults& result, const RdxContext& rdxCtx) {
	try {
		securityCheck(q, rdxCtx);

		RxSelector::NsLocker<const RdxContext> locks(rdxCtx);

		auto mainNsWrp = getNamespace(q.NsName(), rdxCtx);
		const bool isWalQuery = q.IsWALQuery();
		auto mainNs = isWalQuery ? mainNsWrp->awaitMainNs(rdxCtx) : mainNsWrp->getMainNs();

		const auto queriesPerfStatsEnabled = configProvider_.QueriesPerfStatsEnabled();
		const auto queriesThresholdUS = configProvider_.QueriesThresholdUS();
		PerfStatCalculatorMT calc(mainNs->selectPerfCounter_, mainNs->enablePerfCounters_);	 // todo more accurate detect joined queries
		auto& tracker = queriesStatTracker_;
		WrSerializer normalizedSQL, nonNormalizedSQL;
		if (queriesPerfStatsEnabled) {
			q.GetSQL(normalizedSQL, true);
			nonNormalizedSQL.Reserve(normalizedSQL.Cap());
			q.GetSQL(nonNormalizedSQL, false);
		}
		const QueriesStatTracer::QuerySQL sql{normalizedSQL.Slice(), nonNormalizedSQL.Slice()};

		auto hitter = queriesPerfStatsEnabled
			? [&sql, &tracker](bool lockHit, std::chrono::microseconds time) {
				if (lockHit) {
					tracker.LockHit(sql, time);
				} else {
					tracker.Hit(sql, time);
				}
			} : std::function<void(bool, std::chrono::microseconds)>{};

		const bool isSystemNsRequest = isSystemNamespaceNameFast(q.NsName());
		QueryStatCalculator statCalculator(
			std::move(hitter), std::chrono::microseconds(queriesThresholdUS),
			queriesPerfStatsEnabled || configProvider_.GetSelectLoggingParams().thresholdUs >= 0,
			long_actions::MakeLogger<QueryType::QuerySelect>(
				*q, isSystemNsRequest ? LongQueriesLoggingParams{} : configProvider_.GetSelectLoggingParams()));

		StatsLocker::StatsLockT statsSelectLck;
		if (isSystemNsRequest) {
			statsSelectLck = syncSystemNamespaces(q.NsName(), detectFilterNsNames(q), rdxCtx);
		}
		// Lookup and lock namespaces_
		mainNs->updateSelectTime();
		locks.Add(q.NsName(), std::move(mainNs), std::move(mainNsWrp));
		struct {
			bool isWalQuery;
			RxSelector::NsLocker<const RdxContext>& locks;
			const RdxContext& ctx;
		} refs{isWalQuery, locks, rdxCtx};
		q.WalkNested(false, true, true, [this, &refs](ConstQueryImpl nested) {
			const std::string& nestedNs = nested.NsName();
			auto nsWrp = getNamespace(nestedNs, refs.ctx);
			auto ns = refs.isWalQuery ? nsWrp->awaitMainNs(refs.ctx) : nsWrp->getMainNs();
			ns->updateSelectTime();
			refs.locks.Add(nestedNs, std::move(ns), std::move(nsWrp));
		});

		functions::PrecomputedValues precomputedValues;
		auto queryCopy = embedQuery(q, rdxCtx, precomputedValues);

		locks.Lock();
		calc.LockHit();
		statCalculator.LockHit();

		if (statsSelectLck.owns_lock()) {
			// Allow concurrent Refill's preparation for system namespaces during Select execution
			statsSelectLck.unlock();
		}

		const auto ward = rdxCtx.BeforeSimpleState(Activity::InProgress);
		FtFunctionsHolder func;
		RxSelector::DoSelect(q, queryCopy, result, locks, func, rdxCtx);

		// WARNING: unlocks all the namespaces. Everything below works on the data, already owned by the 'result'
		locks.Unlock();

		func.Process(result);

		if (rdxCtx.NeedMaskingDSN()) {
			maskingAsyncConfig(result);
		}
	} catch (const Error& err) {
		if (auto cmpl = rdxCtx.Compl(); cmpl) {
			cmpl(err);
		}
		return err;
	}
	if (auto cmpl = rdxCtx.Compl(); cmpl) {
		cmpl(Error());
	}
	return {};
}

void ReindexerImpl::maskingAsyncConfig(LocalQueryResults& result) const {
	if (result.getNamespacesCount() == 0) {
		return;
	}

	const auto& pt = result.getPayloadType(0);
	if (iequals(pt.Name(), kConfigNamespace)) {
		WrSerializer ser;
		auto maskingConfig = [&](auto config, auto& it, const auto& type) {
			ser.Reset();
			if (auto err = it.GetJSON(ser, false); !err.ok()) {
				throw err;
			}

			gason::JsonParser parser;
			if (auto err = config.FromJSON(parser.Parse(ser.Slice())[type]); !err.ok()) {
				throw err;
			}

			{
				ser.Reset();
				JsonBuilder jb(ser);
				jb.Put("type", type);
				auto configObj = jb.Object(type);
				config.GetJSON(configObj, cluster::MaskingDSN::Enabled);
			}

			ItemImpl item(pt, result.getTagsMatcher(0));

			if (auto err = item.FromJSON(ser.Slice()); !err.ok()) {
				throw err;
			}
			it.GetItemRef().Value() = item.Value();
			result.SaveItemData(std::move(item));
		};

		for (auto& it : result) {
			auto& itemRef = it.GetItemRef();
			Payload pl(result.getPayloadType(itemRef.Nsid()), itemRef.Value());

			VariantArray kr;
			pl.Get("type", kr);
			assertrx_throw(kr.size() == 1);

			auto type = kr[0].As<p_string>().getKeyString();

			if (type == kAsyncReplicationConfigType) {
				maskingConfig(cluster::AsyncReplConfigData{}, it, type);
			} else if (type == kShardingConfigType) {
				maskingConfig(cluster::ShardingConfig{}, it, type);
			}
		}
	}
}

// clang-format off: clang-format-22 misplaces the namespace comment after expanding CATCH_AND_RETURN.
namespace {
// clang-format on
struct [[nodiscard]] EmbeddingData {
	EmbeddingData(size_t id, const std::shared_ptr<const QueryEmbedder>& e, const KnnQueryEntry& kqe) : entryId(id), embedder(e), qe(kqe) {}

	const size_t entryId{std::numeric_limits<size_t>::max()};
	const std::shared_ptr<const QueryEmbedder> embedder;
	const KnnQueryEntry& qe;
};	// namespace

h_vector<FloatVector, 1> calculateEmbedding(const EmbeddingData& embed, const RdxContext& ctx) {
	h_vector<FloatVector, 1> products;
	embed.embedder->Calculate(ctx, embed.qe.Data(), products);
	if (products.size() != 1) {
		throw Error(errNotValid, "Unable to generate vector values with incorrect embedding result for index '{}'", embed.qe.FieldName());
	}

	return products;
}
}  // namespace

template <concepts::OneOf<Query, JoinedQuery> Q>
std::optional<Q> ReindexerImpl::embedKNNQueries(const Q& query, const RdxContext& ctx) {
	h_vector<EmbeddingData, 1> embedHolder;
	ConstQueryImpl queryImpl = Impl(query);
	for (size_t i = 0, s = queryImpl.Entries().Size(); i < s; ++i) {
		queryImpl.Entries().Visit(i,
								  Skip<QueryEntriesBracket, QueryEntry, BetweenFieldsQueryEntry, JoinQueryEntry, AlwaysTrue, AlwaysFalse,
									   SubQueryEntry, SubQueryFieldEntry, MultiDistinctQueryEntry, QueryFunctionEntry, QueryArithmeticEntry,
									   SubQueryFunctionEntry, SubQueryArithmeticEntry>{},
								  [&](const KnnQueryEntry& qe) {
									  if (qe.Format() == KnnQueryEntry::DataFormatType::String) {
										  auto ns = getNamespace(queryImpl.NsName(), ctx);
										  auto embedder = ns->QueryEmbedder(qe.FieldName(), ctx);
										  embedHolder.emplace_back(i, embedder, qe);
									  }
								  });
	}

	std::optional<Q> queryCopy;
	if (!embedHolder.empty()) {
		// do copy with embedding
		queryCopy.emplace(query);
		QueryImpl queryCopyImpl = Impl(*queryCopy);
		for (const auto& embed : embedHolder) {
			try {
				auto products = calculateEmbedding(embed, ctx);
				[[maybe_unused]] auto inserted = queryCopyImpl.template ReplaceQueryEntry<KnnQueryEntry>(
					embed.entryId, embed.qe.FieldName(), products.front(), embed.qe.Params());
				assertrx_throw(inserted == 1);
			} catch (const Error& err) {
				if (err.code() == errAssert) {
					throw err;
				}
				// NOTE: save error in query data
				[[maybe_unused]] auto inserted = queryCopyImpl.template ReplaceQueryEntry<KnnQueryEntry>(
					embed.entryId, embed.qe.FieldName(), err.what(), embed.qe.Params());
				assertrx_throw(inserted == 1);
			}
		}
	}
	return queryCopy;
}

template <concepts::OneOf<Query, JoinedQuery> Q>
void ReindexerImpl::embedNestedQueries(const Query& q, const std::vector<Q>& nestedQueries,
									   std::invocable<Query&, size_t, Q&&> auto replacer, const RdxContext& ctx,
									   std::optional<Query>& queryCopy) {
	for (size_t i = 0, sz = nestedQueries.size(); i < sz; ++i) {
		auto subQueryCopy = embedKNNQueries<Q>(nestedQueries[i], ctx);
		if (subQueryCopy) {
			if (!queryCopy) {
				queryCopy.emplace(q);
			}
			replacer(*queryCopy, i, std::move(subQueryCopy.value()));
		}
	}
}

std::optional<Query> ReindexerImpl::embedQuery(ConstQueryImpl q, const RdxContext& ctx, functions::PrecomputedValues& precomputedValues) {
	const Query& owner = *q;
	std::optional<Query> queryCopy{embedKNNQueries(owner, ctx)};
	OptimizeFunctionEntries<Query>(owner, queryCopy, precomputedValues);
	ConstQueryImpl query{queryCopy ? Impl(*queryCopy) : q};
	embedNestedQueries(
		owner, query.SubQueries(), [](Query& qr, size_t i, Query&& queryN) { Impl(qr).ReplaceSubQuery(i, std::move(queryN)); }, ctx,
		queryCopy);
	embedNestedQueries(
		owner, query.JoinQueries(), [](Query& qr, size_t i, JoinedQuery&& queryN) { Impl(qr).ReplaceJoinQuery(i, std::move(queryN)); }, ctx,
		queryCopy);
	embedNestedQueries(
		owner, query.MergeQueries(), [](Query& qr, size_t i, JoinedQuery&& queryN) { Impl(qr).ReplaceMergeQuery(i, std::move(queryN)); },
		ctx, queryCopy);
	return queryCopy;
}

bool ReindexerImpl::isFulltextOrVector(std::string_view nsName, std::string_view indexName) const {
	const RdxContext rdxCtx;
	auto rlck = nsLock_.RLock(rdxCtx);
	auto it = namespaces_.find(nsName);
	if (it == namespaces_.end()) {
		return false;
	}
	return it->second->IsFulltextOrVector(indexName, rdxCtx);
}

PayloadType ReindexerImpl::getPayloadType(std::string_view nsName) {
	const RdxContext rdxCtx;
	const auto ns = getNamespaceNoThrow(nsName, rdxCtx);
	if (!ns) {
		static const PayloadType pt;
		return pt;
	}
	return ns->GetPayloadType(rdxCtx);
}

Namespace::Ptr ReindexerImpl::getNamespace(std::string_view nsName, const RdxContext& ctx) {
	auto rlck = nsLock_.RLock(ctx);
	auto nsIt = namespaces_.find(nsName);
	if (nsIt != namespaces_.end()) [[likely]] {
		assertrx(nsIt->second);
		return nsIt->second;
	}
	throw Error(errNotFound, "Namespace '{}' does not exist", nsName);
}

Namespace::Ptr ReindexerImpl::getNamespaceNoThrow(std::string_view nsName, const RdxContext& ctx) {
	auto rlck = nsLock_.RLock(ctx);
	const auto nsIt = namespaces_.find(nsName);
	return (nsIt == namespaces_.end()) ? nullptr : nsIt->second;
}

lsn_t ReindexerImpl::setNsVersion(Namespace::Ptr& ns, const std::optional<NsReplicationOpts>& replOpts, const RdxContext& ctx) {
	lsn_t version;
	if (replOpts.has_value()) {
		const auto curVer = ns->GetReplState(ctx).nsVersion;
		if (replOpts->nsVersion.isEmpty()) {
			if (curVer.isEmpty()) {
				version = nsVersion_.GetNext();
			} else {
				version = curVer;
			}
		} else {
			if (!curVer.isEmpty() && replOpts->nsVersion != curVer) {
				throw Error(errWrongReplicationData, "Namespace version missmatch. Expected version: {}, actual version: {}",
							replOpts->nsVersion, curVer);
			}
			nsVersion_.UpdateCounter(replOpts->nsVersion.Counter());
			version = replOpts->nsVersion;
		}
		if (version != curVer) {
			ns->SetNsVersion(version, ctx);
		}
	}
	return version;
}

Error ReindexerImpl::AddIndex(std::string_view nsName, const IndexDef& indexDef, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::AddIndex>(nsName, ctx, indexDef);
}

Error ReindexerImpl::DumpIndex(std::ostream& os, std::string_view nsName, std::string_view index, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::DumpIndex>(nsName, ctx, os, index);
}

Error ReindexerImpl::SetSchema(std::string_view nsName, std::string_view schema, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::SetSchema>(nsName, ctx, schema);
}

Error ReindexerImpl::GetSchema(std::string_view nsName, int format, std::string& schema, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::GetSchema>(nsName, ctx, schema, format);
}

Error ReindexerImpl::UpdateIndex(std::string_view nsName, const IndexDef& indexDef, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::UpdateIndex>(nsName, ctx, indexDef);
}

Error ReindexerImpl::DropIndex(std::string_view nsName, const IndexDef& indexDef, const RdxContext& ctx) {
	return applyNsFunction<&Namespace::DropIndex>(nsName, ctx, indexDef);
}

std::vector<std::pair<std::string, Namespace::Ptr>> ReindexerImpl::getNamespaces(const RdxContext& ctx) {
	auto rlck = nsLock_.RLock(ctx);
	std::vector<std::pair<std::string, Namespace::Ptr>> ret;
	ret.reserve(namespaces_.size());
	for (auto& ns : namespaces_) {
		ret.emplace_back(ns.first, ns.second);
	}
	return ret;
}

std::vector<std::string> ReindexerImpl::getNamespacesNames(const RdxContext& ctx) {
	std::vector<std::string> ret;
	auto rlck = nsLock_.RLock(ctx);
	ret.reserve(namespaces_.size());
	for (auto& ns : namespaces_) {
		ret.emplace_back();
		reindexer::deepCopy(ret.back(), ns.first);	// Forced copy to avoid races with COW strings on centos7
	}
	return ret;
}

Error ReindexerImpl::EnumNamespaces(std::vector<NamespaceDef>& defs, EnumNamespacesOpts opts, const RdxContext& rdxCtx) noexcept {
	try {
		logFmt(LogTrace, "ReindexerImpl::EnumNamespaces ({},{})", opts.options_, opts.filter_);
		defs.resize(0);
		auto nsarray = getNamespaces(rdxCtx);
		for (auto& nspair : nsarray) {
			if (!nspair.second || !opts.MatchFilter(nspair.first, *nspair.second, rdxCtx)) {
				continue;
			}
			if (opts.IsOnlyNames()) {
				defs.emplace_back(nspair.first, NamespaceDef::NameOnly{});
			} else {
				auto nsDef = nspair.second->GetDefinition(rdxCtx);
				if (nsDef.name == nspair.first) {
					defs.emplace_back(std::move(nsDef));
				}
			}
		}

		if (opts.IsWithClosed() && !storagePath_.empty()) {
			std::vector<fs::DirEntry> dirs;
			if (fs::ReadDir(storagePath_, dirs) != 0) {
				return Error(errLogic, "Could not read database dir");
			}

			const auto isOpen = [this, &rdxCtx](std::string_view name) {
				auto rlck = nsLock_.RLock(rdxCtx);
				return namespaces_.find(name) != namespaces_.end();
			};

			for (const auto& d : dirs) {
				if (d.isDir && d.name != "." && d.name != ".." && opts.MatchNameFilter(d.name) &&
					!EmbeddersCache::IsEmbedderSystemName(d.name)) {
					if (isOpen(d.name)) {
						continue;
					}
					if (opts.IsOnlyNames()) {
						// Open and rename can create the storage marker before publishing the namespace.
						auto dirLock = nsLock_.StorageDirLock(d.name, rdxCtx);
						if (!isOpen(d.name) && datastorage::StorageFactory::HasStorageMarker(fs::JoinPath(storagePath_, d.name))) {
							defs.emplace_back(d.name, NamespaceDef::NameOnly{});
						}
						continue;
					}
					assertrx(clusterManager_);
					auto tmpNs =
						std::make_unique<NamespaceImpl>(d.name, std::optional<int32_t>(), *clusterManager_, observers_, embeddersCache_);
					try {
						tmpNs->EnableStorage(storagePath_, StorageOpts(), storageType_, rdxCtx);
						if (opts.IsHideTemporary() && tmpNs->IsTemporary(rdxCtx)) {
							continue;
						}
						defs.push_back(tmpNs->GetDefinition(rdxCtx));
						// NOLINTBEGIN(bugprone-empty-catch)
					} catch (const Error&) {
					}
					// NOLINTEND(bugprone-empty-catch)
				}
			}
		}
	} catch (std::exception& err) {
		return err;
	}
	return {};
}

void ReindexerImpl::backgroundRoutine(net::ev::dynamic_loop& loop) {
	static const RdxContext dummyCtx;
	auto nsBackground = [&]() {
		bgDeleter_.DeleteUnique();
		auto nsarray = getNamespacesNames(dummyCtx);
		for (const auto& name : nsarray) {
			try {
				auto ns = getNamespace(name, dummyCtx);
				ns->BackgroundRoutine(nullptr);
			} catch (std::exception& err) {
				logFmt(LogWarning, "backgroundRoutine() failed with ns '{}': {}", name, err.what());
			} catch (...) {
				logFmt(LogWarning, "backgroundRoutine() failed with ns '{}': unknown exception", name);
			}
		}
		for (auto& watcher : configWatchers_) {
			watcher.Check();
		}
	};

	net::ev::periodic t;
	t.set(loop);
	t.set([&nsBackground](net::ev::timer&, int) noexcept {
		try {
			nsBackground();
		} catch (std::exception& e) {
			logFmt(LogError, "Unexpected exception in background thread: {}", e.what());
		} catch (...) {
			logFmt(LogError, "Unexpected exception in background thread: ???");
		}
	});
	t.start(0.1, 0.1);

	while (!dbDestroyed_.load(std::memory_order_relaxed)) {
		loop.run();
	}
	nsBackground();
}

void ReindexerImpl::annCachingRoutine(net::ev::dynamic_loop& loop) {
	static const RdxContext dummyCtx;
	auto updateAnnStorageCache = [&]() {
		auto nsarray = getNamespacesNames(dummyCtx);
		for (const auto& name : nsarray) {
			try {
				auto ns = getNamespace(name, dummyCtx);
				ns->ANNCachingRoutine();
			} catch (std::exception& err) {
				logFmt(LogWarning, "annCachingRoutine() failed: '{}'", err.what(), name);
			} catch (...) {
				logFmt(LogWarning, "annCachingRoutine() failed with ns: '{}'", name);
			}
		}
	};

	net::ev::periodic t;
	t.set(loop);
	t.set([&updateAnnStorageCache](net::ev::timer&, int) noexcept {
		try {
			updateAnnStorageCache();
		} catch (std::exception& e) {
			logFmt(LogError, "Unexpected exception in ann storage cache thread: {}", e.what());
		} catch (...) {
			logFmt(LogError, "Unexpected exception in ann storage cache thread: ???");
		}
	});
	t.start(1.0, 1.0);

	while (!dbDestroyed_.load(std::memory_order_relaxed)) {
		loop.run();
	}
}

void ReindexerImpl::storageFlushingRoutine(net::ev::dynamic_loop& loop) {
	static const RdxContext dummyCtx;
	struct [[nodiscard]] ErrorInfo {
		Error lastError;
		uint64_t skippedErrorMsgs = 0;
	};
	std::unordered_map<std::string, ErrorInfo> errors;
	auto nsFlush = [&]() {
		auto nsarray = getNamespacesNames(dummyCtx);
		std::unordered_map<std::string, ErrorInfo> newErrors;
		for (const auto& name : nsarray) {
			try {
				auto ns = getNamespace(name, dummyCtx);
				ns->StorageFlushingRoutine();
			} catch (Error& err) {
				bool printMsg = false;
				auto found = errors.find(name);
				ErrorInfo* errInfo = nullptr;
				if (found != errors.end()) {
					auto bucket = errors.extract(found);
					errInfo = &bucket.mapped();
					newErrors.insert(std::move(bucket));
				} else {
					errInfo = &newErrors[name];
				}
				if (errInfo->lastError != err) {
					printMsg = true;
					errInfo->lastError = std::move(err);
				} else if (++errInfo->skippedErrorMsgs % 1000 == 0) {
					printMsg = true;
				}
				if (printMsg) {
					if (errInfo->skippedErrorMsgs) {
						logFmt(LogWarning, "storageFlushingRoutine() failed: '{}' ({} successive errors on ns '{}')",
							   errInfo->lastError.what(), errInfo->skippedErrorMsgs + 1, name);
					} else {
						logFmt(LogWarning, "storageFlushingRoutine() failed: '{}'", errInfo->lastError.what(), name);
					}
				}
			} catch (...) {
				logFmt(LogWarning, "storageFlushingRoutine() failed with ns: '{}'", name);
			}
		}
		errors = std::move(newErrors);
	};

	net::ev::periodic t;
	t.set(loop);
	t.set([this, &nsFlush](net::ev::timer&, int) noexcept {
		try {
			nsFlush();
			(void)this;
#ifdef REINDEX_WITH_GPERFTOOLS
			this->heapWatcher_.CheckHeapUsagePeriodic();
#endif
		} catch (std::exception& e) {
			logFmt(LogError, "Unexpected exception in flushing thread: {}", e.what());
		} catch (...) {
			logFmt(LogError, "Unexpected exception in flushing thread: ???");
		}
	});
	t.start(0.1, 0.1);

	while (!dbDestroyed_.load(std::memory_order_relaxed)) {
		loop.run();
	}
	nsFlush();
}

void ReindexerImpl::createSystemNamespaces() {
	const RdxContext dummyCtx;
	for (const auto& nsDef : kSystemNsDefs) {
		auto nsPtr = getNamespaceNoThrow(nsDef.name, dummyCtx);
		if (!nsPtr) {
			auto err = addNamespace(nsDef, std::nullopt, nullptr, dummyCtx);
			if (!err.ok()) {
				logFmt(LogWarning, "Unable to create system namespace '{}': {}", nsDef.name, err.what());
			}
		}
	}
}

Error ReindexerImpl::tryLoadShardingConf(const RdxContext& ctx) noexcept {
	try {
		Item item = NewItem(kConfigNamespace, ctx);
		if (!item.Status().ok()) {
			return item.Status();
		}
		auto config = shardingConfig_.Get();
		WrSerializer ser;
		{
			JsonBuilder jb{ser};
			jb.Put("type", kShardingConfigType);
			auto shardCfgObj = jb.Object(kShardingConfigType);
			if (config) {
				config->GetJSON(shardCfgObj, cluster::MaskingDSN::Disabled);
			}
		}
		Error err = item.FromJSON(ser.Slice());
		if (!err.ok()) {
			return err;
		}
		return config ? Upsert(kConfigNamespace, item, ctx) : Delete(kConfigNamespace, item, ctx);
	} CATCH_AND_RETURN
}

void ReindexerImpl::handleDropANNCacheAction(const gason::JsonNode& action, const RdxContext& ctx) {
	using namespace std::string_view_literals;
	auto& nsNode = action["namespace"sv];
	auto& indexNode = action["index"sv];
	std::string_view indexName;
	if (!indexNode.isEmpty() && indexNode.As<std::string_view>() != kWildcard) {
		indexName = indexNode.As<std::string_view>();
	}
	if (nsNode.isEmpty() || nsNode.As<std::string_view>() == kWildcard) {
		for (auto& ns : getNamespaces(ctx)) {
			ns.second->DropANNStorageCache(indexName, ctx);
		}
	} else if (auto ns = getNamespaceNoThrow(nsNode.As<std::string_view>(), ctx); ns) {
		ns->DropANNStorageCache(indexName, ctx);
	}
}

void ReindexerImpl::handleRebuildIVFIndexAction(const gason::JsonNode& action, const RdxContext& ctx) {
	using namespace std::string_view_literals;
	auto& nsNode = action["namespace"sv];
	auto& indexNode = action["index"sv];
	auto& dataPartNode = action["data_part"sv];
	std::string_view indexName;
	float dataPart = 1.0;
	if (!indexNode.isEmpty() && indexNode.As<std::string_view>() != kWildcard) {
		indexName = indexNode.As<std::string_view>();
	}
	if (!dataPartNode.isEmpty()) {
		dataPart = dataPartNode.As<float>();
	}
	if (nsNode.isEmpty() || nsNode.As<std::string_view>() == kWildcard) {
		for (auto& ns : getNamespaces(ctx)) {
			ns.second->RebuildIVFIndex(indexName, dataPart, ctx);
		}
	} else if (auto ns = getNamespaceNoThrow(nsNode.As<std::string_view>(), ctx); ns) {
		ns->RebuildIVFIndex(indexName, dataPart, ctx);
	}
}

void ReindexerImpl::createEmbeddings(const Namespace::Ptr& ns, uint32_t batchSize, const RdxContext& ctx) {
	bool embeddersDetected = false;
	auto payloadType = ns->GetPayloadType(ctx);
	for (int field = 1, numFields = payloadType->NumFields(); field < numFields; field++) {
		if (payloadType->Field(field).UpsertEmbedder()) {
			embeddersDetected = true;
			break;
		}
	}
	if (!embeddersDetected) {
		logFmt(LogWarning, "Can't find embedders in namespace '{}'", ns->GetName(ctx));
		return;
	}

	const auto realBatchSize = (batchSize == 0) ? kDefaultEmbeddingBatchSize : batchSize;
	logFmt(LogInfo, "Action 'create_embeddings' start: batch_size - {}", realBatchSize);

	auto nsName = ns->GetName(ctx);
	const auto query = Query(nsName).SelectAllFields();

	LocalQueryResults result;
	auto err = Select(Impl(query), result, ctx);
	if (!err.ok()) {
		throw err;
	}
	if (result.Count() == 0) {
		return;	 // NOTE: nothing to do
	}

	auto ltx = NewTransaction(nsName, ctx);
	if (!ltx.Status().ok()) {
		throw ltx.Status();
	}
	Transaction tx(std::move(ltx));

	auto doTransaction = [&](Transaction&& tx, const RdxContext& ctx) {
		auto ltx = Transaction::Transform(std::move(tx));
		LocalQueryResults dummy;
		auto err = CommitTransaction(ltx, dummy, ctx);
		if (!err.ok()) {
			throw err;
		}
	};

	uint64_t totalItemCounter = 0;
	uint32_t trItemCounter = 0;
	reindexer::WrSerializer ser;
	for (auto it : result) {
		{
			auto item = it.GetItem();
			err = it.GetCJSON(ser, false);
			if (!err.ok()) {
				throw err;
			}
		}

		{
			Item trItem = tx.NewItem();
			err = trItem.FromCJSON(ser.Slice(), false);
			if (!err.ok()) {
				throw err;
			}
			ser.Reset();
			err = tx.Update(std::move(trItem));
			if (!err.ok()) {
				throw err;
			}
			++trItemCounter;
		}

		if (trItemCounter >= realBatchSize) {
			doTransaction(std::move(tx), ctx);
			totalItemCounter += trItemCounter;
			logFmt(LogTrace, "Action 'create_embeddings' step: pack {}, total {}", trItemCounter, totalItemCounter);

			ltx = NewTransaction(nsName, ctx);
			if (!ltx.Status().ok()) {
				throw ltx.Status();
			}
			tx = Transaction(std::move(ltx));
			trItemCounter = 0;
		}
	}
	result.Clear();

	if (trItemCounter > 0) {
		doTransaction(std::move(tx), ctx);
		totalItemCounter += trItemCounter;
		logFmt(LogTrace, "Action 'create_embeddings' final step: pack {}, total {}", trItemCounter, totalItemCounter);
	}

	logFmt(LogInfo, "Action 'create_embeddings' ended. {} documents processed", totalItemCounter);
}

void ReindexerImpl::handleCreateEmbeddingsAction(const gason::JsonNode& action, const RdxContext& ctx) {
	using namespace std::string_view_literals;
	const auto nsName = action["namespace"sv].As<std::string_view>(kWildcard);
	const auto batchSize = action["batch_size"sv].As<uint32_t>(kDefaultEmbeddingBatchSize);
	const bool localRequest = ctx.GetOriginLSN().isEmpty();
	const bool skipClusterNs =
		localRequest && nsName == kWildcard && clusterManager_->GetRaftInfo(false, ctx).role == cluster::RaftInfo::Role::Follower;
	if (localRequest && (nsName == kWildcard || clusterManager_->NamespaceIsInClusterConfig(nsName))) {
		if (!skipClusterNs) {
			// Initial sync can create or replace namespaces. Resolve them and read the documents only after it completes.
			clusterManager_->AwaitInitialSync(ctx);
		}
		ThrowOnCancel(ctx);
	}
	// Only the outer action reports completion. Once RAFT is ready, process batches without cancellation.
	auto embedCtx = ctx.NoCancelAndCompletion();
	embedCtx.WithNoWaitSync(false);
	if (nsName == kWildcard) {
		for (const auto& [name, ns] : getNamespaces(embedCtx)) {
			if (skipClusterNs && !isSystemNamespaceNameFast(name) &&
				clusterManager_->NamespaceIsInClusterConfig(demangleTmpNamespaceName(name))) {
				logFmt(LogWarning, "Action 'create_embeddings' skipped cluster namespace '{}' on a RAFT follower", name);
				continue;
			}
			createEmbeddings(ns, batchSize, embedCtx);
		}
	} else if (auto ns = getNamespaceNoThrow(nsName, embedCtx); ns) {
		createEmbeddings(ns, batchSize, embedCtx);
	}
}

void ReindexerImpl::handleClearEmbeddersCacheAction(const gason::JsonNode& action) {
	using namespace std::string_view_literals;
	const auto& tagNode = action["cache_tag"sv];
	std::string_view tagName;
	if (!tagNode.isEmpty()) {
		tagName = tagNode.As<std::string_view>();
	}
	embeddersCache_->Clear(tagName);
}

Error ReindexerImpl::initSystemNamespaces() {
	createSystemNamespaces();

	LocalQueryResults results;
	const Query configQuery{kConfigNamespace};
	auto err = Select(Impl(configQuery), results, RdxContext());
	if (!err.ok()) {
		return err;
	}

	bool hasBaseReplicationConfig = false;
	bool hasAsyncReplicationConfig = false;
	bool hasShardingConfig = false;

	// Fail earlier
	// Reading config files first
	{
		logFmt(LogInfo, "Attempting to load replication config from '{}'", kReplicationConfFilename);
		err = tryLoadConfFromFile<kReplicationConfigType, ReplicationConfigData>(kReplicationConfFilename);
		if (err.ok()) {
			hasBaseReplicationConfig = true;
			logFmt(LogInfo, "Replication config loaded from '{}'", kReplicationConfFilename);
		} else if (err.code() == errNotFound) {
			logFmt(LogInfo, "Not found '{}'", kReplicationConfFilename);
		} else {
			return Error(err.code(), "Failed to load general replication config file: '{}'", err.what());
		}
	}

	{
		logFmt(LogInfo, "Attempting to load async replication config from '{}'", kAsyncReplicationConfFilename);
		err = tryLoadConfFromFile<kAsyncReplicationConfigType, cluster::AsyncReplConfigData>(kAsyncReplicationConfFilename);
		if (err.ok()) {
			hasAsyncReplicationConfig = true;
			logFmt(LogInfo, "Async replication config loaded from '{}'", kAsyncReplicationConfFilename);
		} else if (err.code() == errNotFound) {
			logFmt(LogInfo, "Not found '{}'", kAsyncReplicationConfFilename);
		} else {
			return Error(err.code(), "Failed to load async replication config file: '{}'", err.what());
		}
	}

	if (shardingConfig_) {
		// Ignore error check here (it always returns fake error for now)
		[[maybe_unused]] auto _ = tryLoadShardingConf();
		if (err.ok() || (err.code() == errLogic)) {
			hasShardingConfig = true;
		}
	}

	// Filling rest of default config
	if (results.Count() == 0) {
		logFmt(LogInfo, "Initializing default DB config for missed sections");
		for (const auto& conf : kDefDBConfig) {
			if (!hasBaseReplicationConfig || !hasAsyncReplicationConfig || !hasShardingConfig) {
				gason::JsonParser parser;
				gason::JsonNode configJson = parser.Parse(std::string_view(conf));
				const std::string_view type = configJson["type"].As<std::string_view>();
				if ((type == kReplicationConfigType && hasBaseReplicationConfig) ||
					(type == kAsyncReplicationConfigType && hasAsyncReplicationConfig) ||
					(type == kShardingConfigType && shardingConfig_ && hasShardingConfig)) {
					continue;
				}
			}

			Item item = NewItem(kConfigNamespace, RdxContext());
			if (!item.Status().ok()) {
				return item.Status();
			}
			err = item.FromJSON(conf);
			if (!err.ok()) {
				return err;
			}
			err = insertDontUpdateSystemNS(kConfigNamespace, item, RdxContext());
			if (!err.ok()) {
				return err;
			}
		}
	}

	// #config probably was updated, so we need to reload previous results
	results = LocalQueryResults();
	err = Select(Impl(configQuery), results, RdxContext());
	if (!err.ok()) {
		return err;
	}

	{
		logFmt(LogInfo, "Reading configuration from namespace #config");
		for (auto it : results) {
			auto item = it.GetItem(false);
			try {
				gason::JsonParser parser;
				gason::JsonNode configJson = parser.Parse(item.GetJSON());
				const std::string_view type = configJson["type"].As<std::string_view>();

				if ((type == kReplicationConfigType && hasBaseReplicationConfig) ||
					(type == kAsyncReplicationConfigType && hasAsyncReplicationConfig) ||
					(type == kShardingConfigType && shardingConfig_ && hasShardingConfig)) {
					continue;
				}

				updateConfigProvider(configJson, true);
			} catch (const Error& err) {
				return err;
			}
		}
		if (auto configLoadErrors = configProvider_.GetConfigParseErrors()) {
			logFmt(LogError, "Config load errors:\n{}", configLoadErrors.what());
		}
	}
	asyncReplConfig_.PublishInitial();

	auto replConfig = configProvider_.GetReplicationConfig();
	// FIXME: Validate serverId before setting it and make SetServer noexcept
	nsVersion_.SetServer(replConfig.serverID);

	// Update nsVersion.serverID for system namespaces
	RdxContext ctx;
	auto namespaces = getNamespaces(ctx);
	for (auto& ns : namespaces) {
		if (ns.second->IsSystem(ctx)) {
			ns.second->OnConfigUpdated(configProvider_, ctx);
		}
	}
	return {};
}

template <const char* type, typename ConfigT>
Error ReindexerImpl::tryLoadConfFromFile(const std::string& filename) {
	std::string yamlConf;
	int res = fs::ReadFile(fs::JoinPath(storagePath_, filename), yamlConf);
	if (res > 0) {
		return tryLoadConfFromYAML<type, ConfigT>(yamlConf);
	}
	return Error(errNotFound);
}

template <const char* type, typename ConfigT>
Error ReindexerImpl::tryLoadConfFromYAML(const std::string& yamlConf) {
	if (yamlConf.empty()) {
		return Error(errNotFound);
	}

	ConfigT config;
	Error err = config.FromYAML(yamlConf);
	if (!err.ok()) {
		logFmt(LogError, "Error parsing config YML for {}: {}", type, err.what());
		return Error(err.code(), "Error parsing config YML for {}: {}", type, err.what());
	} else {
		WrSerializer ser;
		JsonBuilder jb(ser);
		jb.Put("type", type);
		auto jsonNode = jb.Object(type);
		if constexpr (std::is_same_v<ConfigT, cluster::AsyncReplConfigData>) {
			config.GetJSON(jsonNode, cluster::MaskingDSN::Disabled);
		} else {
			config.GetJSON(jsonNode);
		}
		jsonNode.End();
		jb.End();

		Item item = NewItem(kConfigNamespace, RdxContext());
		if (!item.Status().ok()) {
			return item.Status();
		}
		err = item.Unsafe().FromJSON(ser.Slice());
		if (!err.ok()) {
			return err;
		}
		return Upsert(kConfigNamespace, item, RdxContext());
	}
}

void ReindexerImpl::completeConfigUpdate(const RdxContext& ctx) {
	for (auto& ns : getNamespaces(ctx)) {
		ns.second->OnConfigUpdated(configProvider_, ctx);
	}
	if (replicationEnabled_ && !dbDestroyed_) {
		if (clusterManager_->IsExpectingAsyncReplStartup()) {
			if (Error err = clusterManager_->StartAsyncRepl()) {
				throw err;
			}
		}
		if (clusterManager_->IsExpectingClusterStartup()) {
			if (Error err = clusterManager_->StartClusterRepl()) {
				throw err;
			}
		}
	}
}

void ReindexerImpl::updateToSystemNamespace(std::string_view nsName, Item& item, const RdxContext& rdxCtx) {
	const RdxContext ctx = rdxCtx.NoCancel();
	ctx.WithNoWaitSync(true);
	if (isConfigChange(nsName, item)) {
		try {
			gason::JsonParser parser;
			gason::JsonNode configJson = parser.Parse(item.GetJSON());
			const auto type = configJson["type"].As<std::string_view>();
			if (type == kAsyncReplicationConfigType) {
				throw Error(errLogic, "Async replication config requires the locked config update path");
			}
			bool isChangedActivityStats = configProvider_.ActivityStatsEnabled();
			updateConfigProvider(configJson);

			isChangedActivityStats = isChangedActivityStats != configProvider_.ActivityStatsEnabled();
			if (isChangedActivityStats) {
				activities_.Reset();
			}

			if (type == kReplicationConfigType && !configJson[kReplicationConfigType].isEmpty()) {
				auto replConf = configProvider_.GetReplicationConfig();
				updateConfFile(replConf, kReplicationConfFilename);
				{
					auto wlck = nsLock_.SimpleWLock(ctx);
					// FIXME: Validate serverId before setting it and make SetServer noexcept
					nsVersion_.SetServer(replConf.serverID);
				}
				clusterManager_->Configure(std::move(replConf));
			}

			if (type == kShardingConfigType && !configJson[kShardingConfigType].isEmpty()) {
				throw Error(errLogic, "Sharding configuration can not be updated directly. Use 'apply_sharding_config' action instead");
			}

			if (type == kActionConfigType) {
				handleConfigAction(configJson[kActionConfigType], getNamespaces(ctx), ctx, rdxCtx);
			}
			completeConfigUpdate(ctx);
		} catch (gason::Exception& e) {
			throw Error(errParseJson, "JSON parsing error: {}", e.what());
		}
	} else if (nsName == kQueriesPerfStatsNamespace) {
		queriesStatTracker_.Reset();
	} else if (nsName == kPerfStatsNamespace) {
		for (auto& ns : getNamespaces(ctx)) {
			ns.second->ResetPerfStat(ctx);
		}
	} else if (nsName == kClusterConfigNamespace) {
		//  TODO: reconfigure sync cluster
		// Separate namespace is required, because it has to be replicated into all cluster nodes
		// and other system namespaces are not replicable
	}
}

void ReindexerImpl::handleConfigAction(const gason::JsonNode& action, const std::vector<std::pair<std::string, Namespace::Ptr>>& namespaces,
									   const RdxContext& ctx, const RdxContext& requestCtx) {
	if (!action.isEmpty()) {
		std::string_view command = action["command"].As<std::string_view>();
		if (command == "set_leader_node"sv) {
			if (!clusterConfig_) {
				throw Error(errLogic,
							"Cluster replicator is not configured. Command 'set_leader_node' is only available for cluster node.");
			}
			const int newLeaderId = action["server_id"].As<int>(-1);
			if (newLeaderId == -1) {
				throw Error(errLogic, "Expecting 'server_id' in 'set_leader_node' command");
			}
			cluster::RaftInfo info = clusterManager_->GetRaftInfo(false, ctx);	// current node leader or follower

			if (info.leaderId == newLeaderId) {
				return;
			}

			if (!clusterConfig_->NodeIndexExistsForServerId(newLeaderId)) {
				throw Error(errLogic, "Cluster config. Cannot find node index for ServerId({})", newLeaderId);
			}

			clusterManager_->SetDesiredLeaderId(newLeaderId, true);
		} else if (command == "restart_replication"sv) {
			clusterManager_->StopAsyncRepl();
		} else if (command == "synchronize_replication_roles"sv) {
			const auto result{clusterManager_->SynchronizeReplicationRoles()};
			for (const auto& node : result.nodes) {
				logFmt(LogWarning,
					   "Replication roles synchronization on '{}': namespaces_attempted={}, namespaces_reset={}, last_error='{}'", node.dsn,
					   node.namespacesAttempted, node.namespacesReset, node.lastError.what());
			}
		} else if (command == "reset_replication_role"sv) {
			std::string_view name{action["namespace"].As<std::string_view>()};
			if (name.empty()) {
				for (auto& ns : namespaces) {
					if (!isTmpNamespaceName(ns.first)) {
						resetReplicationRole(ns.first, *ns.second, ctx);
					}
				}
			} else {
				auto ns = getNamespaceNoThrow(name, ctx);
				if (clusterManager_->NamespaceIsInClusterConfig(name)) {
					const auto status = ns ? ns->GetReplState(ctx).clusterStatus : ClusterOperationStatus();
					if (!ns || status.isPrimary) {
						throw Error(errLogic, "Role of the cluster namespace may not be dropped");
					}
					if (status.role != ClusterOperationStatus::Role::None) {
						throw Error(errLogic, "Ownership of the cluster namespace '{}' may be reset on the RAFT leader only", name);
					}
				}
				if (ns) {
					resetReplicationRole(name, *ns, ctx);
				}
			}
		} else if (command == "set_log_level"sv) {
			std::string_view type = action["type"].As<std::string_view>();
			const auto level = logLevelFromString(action["level"].As<std::string_view>("info"));
			if (type == "async_replication"sv) {
				clusterManager_->SetAsyncReplicatonLogLevel(level);
			} else if (type == "cluster"sv) {
				clusterManager_->SetClusterReplicatonLogLevel(level);
			} else {
				throw Error(errParams, "Unknown logs type in config-action: '{}'", type);
			}
		} else if (command == "drop_ann_storage_cache"sv) {
			handleDropANNCacheAction(action, ctx);
		} else if (command == "rebuild_ivf_index"sv) {
			handleRebuildIVFIndexAction(action, ctx);
		} else if (command == "create_embeddings"sv) {
			handleCreateEmbeddingsAction(action, requestCtx);
		} else if (command == "clear_embedders_cache"sv) {
			handleClearEmbeddersCacheAction(action);
		}

		if (const auto it = proxyCallbacks_.find({command, CallbackT::Type::User}); it != proxyCallbacks_.end()) {
			it->second(action, CallbackT::EmptyT{}, ctx);
		}
	}
}

void ReindexerImpl::resetReplicationRole(std::string_view nsName, Namespace& ns, const RdxContext& ctx) {
	if (!clusterManager_->NamespaceIsInClusterConfig(nsName)) {
		ns.SetClusterOperationStatus(ClusterRoleStatus(), ctx);
	}
	// RAFT followers get the ownership from the leader
	const auto status = ns.GetReplState(ctx).clusterStatus;
	if (!status.isPrimary && status.role == ClusterOperationStatus::Role::None) {
		setNsIsPrimary(nsName, ns, IsPrimary_True, ctx);
	}
}

void ReindexerImpl::setNsIsPrimary(std::string_view nsName, Namespace& ns, IsPrimary isPrimary, const RdxContext& ctx) {
	ns.SetIsPrimary(isPrimary, ctx);
	if (clusterManager_->NamespaceIsInClusterConfig(nsName)) {
		// RAFT followers get the namespace ownership from the leader on the namespace resync
		// TODO: #2550 Replicate the ownership via consensus as an ordered record, which moves the namespace's LSN. The resync is a
		// stand-in: it is not awaited, the new leader's initial sync does not see it, and the async replicas resync the namespace too
		const auto replWard = ctx.BeforeSimpleState(Activity::WaitReplication);
		auto err = observers_.SendAsyncUpdate(
			{updates::URType::ResyncNamespaceGeneric, NamespaceName(nsName), lsn_t(0, 0), lsn_t(0, 0), ctx.EmitterServerId()}, ctx);
		if (!err.ok()) {
			throw err;
		}
	}
}

void ReindexerImpl::setIsPrimaryFromClusterTargetReplication(std::string_view nsName, IsPrimary isPrimary, const RdxContext& ctx) {
	if (!clusterManager_->IsInitialSyncDone()) {
		throw Error(errWrongReplicationData, "Can't change ownership from the primary cluster: node is not a synchronized RAFT leader");
	}
	if (!clusterManager_->NamespaceIsInClusterConfig(nsName)) {
		cluster::throwNotInSecondaryRaftConfig(nsName);
	}
	setNsIsPrimary(nsName, *getNamespace(nsName, ctx), isPrimary, ctx);
}

void ReindexerImpl::updateConfigProvider(const gason::JsonNode& config, bool autoCorrect) {
	if (auto err = configProvider_.FromJSONItem(config, autoCorrect); !err.ok()) {
		if (autoCorrect) {
			logFmt(LogError, "DBConfigProvider: Non fatal error {} \"{}\"", int(err.code()), err.what());
			return;
		}

		throw err;
	}
}

template <typename ConfigT>
void ReindexerImpl::updateConfFile(const ConfigT& newConf, std::string_view filename) {
	WrSerializer ser;
	newConf.GetYAML(ser);
	for (auto& watcher : configWatchers_) {
		if (watcher.Filename() != filename) {
			continue;
		}
		auto err = watcher.RewriteFile(std::string(ser.Slice()), [&newConf](const std::string& content) {
			ConfigT config;
			Error err = config.FromYAML(content);
			return err.ok() && (config == newConf);
		});
		if (!err.ok()) {
			throw err;
		}
		break;
	}
}

template void ReindexerImpl::updateConfFile(const cluster::AsyncReplConfigData&, std::string_view);

ReindexerImpl::FilterNsNamesT ReindexerImpl::detectFilterNsNames(ConstQueryImpl q) {
	FilterNsNamesT res;
	struct [[nodiscard]] BracketRange {
		uint32_t begin;
		uint32_t end;
	};

	h_vector<BracketRange, 4> notBrackets;
	const auto& entries = q.Entries();
	for (uint32_t i = 0, sz = entries.Size(); i < sz; ++i) {
		const auto op = entries.GetOperation(i);
		if (op == OpOr) {
			return std::nullopt;
		}
		if (entries.Is<QueryEntry>(i)) {
			auto& qe = entries.Get<QueryEntry>(i);
			if (qe.FieldName() == kNsNameField) {
				if (op == OpNot) {
					return std::nullopt;
				}
				if (std::find_if(notBrackets.begin(), notBrackets.end(),
								 [i](const BracketRange& br) noexcept { return i >= br.begin && i < br.end; }) != notBrackets.end()) {
					return std::nullopt;
				}
				if (qe.Condition() != CondSet && qe.Condition() != CondEq) {
					return std::nullopt;
				}
				if (res.has_value()) {
					return std::nullopt;
				}
				res.emplace();
				res->reserve(qe.Values().size());
				for (auto& v : qe.Values()) {
					if (!v.Type().Is<KeyValueType::String>()) {
						return std::nullopt;
					}
					res->emplace_back(v.As<std::string>());
				}
			}
		} else if (entries.Is<BetweenFieldsQueryEntry>(i)) {
			auto& qe = entries.Get<BetweenFieldsQueryEntry>(i);
			if (qe.LeftFieldName() == kNsNameField || qe.RightFieldName() == kNsNameField) {
				return std::nullopt;
			}
		} else if (op == OpNot && entries.IsSubTree(i)) {
			notBrackets.emplace_back(BracketRange{.begin = i, .end = uint32_t(entries.Size(i))});
		}
	}
	for (auto& jq : q.JoinQueries()) {
		if (JoinedImpl(jq).GetJoinType() == OrInnerJoin) {
			return std::nullopt;
		}
	}
	return res;
}

ReindexerImpl::StatsLocker::StatsLockT ReindexerImpl::syncSystemNamespaces(std::string_view sysNsName, const FilterNsNamesT& filterNsNames,
																		   const RdxContext& ctx) {
	logFmt(
		LogTrace, "ReindexerImpl::syncSystemNamespaces ({},{})", sysNsName,
		filterNsNames.has_value() ? (filterNsNames->size() == 1 ? (*filterNsNames)[0] : std::to_string(filterNsNames->size())) : "<all>");

	StatsLocker::StatsLockT resultLock;

	auto forEachNS = [&](
						 const Namespace::Ptr& sysNs, bool withSystem,
						 const std::function<bool(std::string_view nsName, const Namespace::Ptr&, WrSerializer&)>& filler,
						 const std::function<bool(WrSerializer&)>& embedders = [](WrSerializer&) { return false; }) {
		const auto nsarray = getNamespaces(ctx);
		WrSerializer ser;
		std::vector<Item> items;
		items.reserve(nsarray.size());
		const auto activityCtx = ctx.OnlyActivity();
		for (auto& nspair : nsarray) {
			if (filterNsNames.has_value()) {
				if (std::find_if(filterNsNames->cbegin(), filterNsNames->cend(), [&nspair](std::string_view name) noexcept {
						return iequals(nspair.first, name);
					}) == filterNsNames->cend()) {
					continue;
				}
			}
			if (isSystemNamespaceNameFast(nspair.first) && !withSystem) {
				continue;
			}
			ser.Reset();
			if (filler(nspair.first, nspair.second, ser)) {
				auto& item = items.emplace_back(sysNs->NewItem(ctx));
				if (!item.Status().ok()) {
					throw item.Status();
				}
				auto err = item.FromJSON(ser.Slice());
				if (!err.ok()) {
					throw err;
				}
			}
		}
		ser.Reset();
		if (embedders(ser)) {
			auto& item = items.emplace_back(sysNs->NewItem(ctx));
			if (!item.Status().ok()) {
				throw item.Status();
			}
			auto err = item.FromJSON(ser.Slice());
			if (!err.ok()) {
				throw err;
			}
		}
		resultLock = statsLocker_.LockIfRequired(sysNsName, ctx);
		sysNs->Refill(items, ctx);
	};

	if (sysNsName == kPerfStatsNamespace) {
		if (configProvider_.PerfStatsEnabled()) {
			forEachNS(getNamespace(kPerfStatsNamespace, ctx), false,
					  [&ctx](std::string_view nsName, const Namespace::Ptr& nsPtr, WrSerializer& ser) {
						  auto stats = nsPtr->GetPerfStat(ctx);
						  bool notRenamed = iequals(stats.name, nsName);
						  if (notRenamed) {
							  stats.GetJSON(ser);
						  }
						  return notRenamed;
					  });
		}
	} else if (sysNsName == kMemStatsNamespace) {
		if (configProvider_.MemStatsEnabled()) {
			forEachNS(
				getNamespace(kMemStatsNamespace, ctx), false,
				[&ctx](std::string_view nsName, const Namespace::Ptr& nsPtr, WrSerializer& ser) {
					auto stats = nsPtr->GetMemStat(ctx);
					bool notRenamed = iequals(stats.name, nsName);
					if (notRenamed) {
						stats.GetJSON(ser);
					}
					return notRenamed;
				},
				[&](WrSerializer& ser) {
					if (embeddersCache_->IsActive()) {
						auto stats = embeddersCache_->GetMemStat();
						stats.GetJSON(ser);
						return true;
					}
					return false;
				});
		}
	} else if (sysNsName == kNamespacesNamespace) {
		forEachNS(getNamespace(kNamespacesNamespace, ctx), true,
				  [&ctx](std::string_view nsName, const Namespace::Ptr& nsPtr, WrSerializer& ser) {
					  auto stats = nsPtr->GetDefinition(ctx);
					  bool notRenamed = iequals(stats.name, nsName);
					  if (notRenamed) {
						  stats.GetJSON(ser, ExtraIndexDescription_True);
					  }
					  return notRenamed;
				  });
	} else if (sysNsName == kQueriesPerfStatsNamespace) {
		if (configProvider_.QueriesPerfStatsEnabled()) {
			const auto data = queriesStatTracker_.Data();
			WrSerializer ser;
			std::vector<Item> items;
			items.reserve(data.size());
			auto queriesperfstatsNs = getNamespace(kQueriesPerfStatsNamespace, ctx);
			for (const auto& stat : data) {
				ser.Reset();
				stat.GetJSON(ser);
				auto& item = items.emplace_back(queriesperfstatsNs->NewItem(ctx));
				if (!item.Status().ok()) {
					throw item.Status();
				}
				auto err = item.FromJSON(ser.Slice());
				if (!err.ok()) {
					throw err;
				}
			}
			queriesperfstatsNs->Refill(items, ctx);
		}
	} else if (sysNsName == kActivityStatsNamespace) {
		auto data = activities_.List(configProvider_.GetReplicationConfig().serverID);
		modelRegistry_->AppendUploadActivities(data);
		std::vector<Item> items;
		WrSerializer ser;
		items.reserve(data.size());
		auto activityNs = getNamespace(kActivityStatsNamespace, ctx);
		for (const auto& act : data) {
			ser.Reset();
			act.GetJSON(ser);
			auto& item = items.emplace_back(activityNs->NewItem(ctx));
			if (!item.Status().ok()) {
				throw item.Status();
			}
			auto err = item.FromJSON(ser.Slice());
			if (!err.ok()) {
				throw err;
			}
		}
		activityNs->Refill(items, ctx);
	} else if (sysNsName == kClientsStatsNamespace) {
		if (config_.clientsStats) {
			std::vector<ClientStat> clientInf;
			WrSerializer ser;
			config_.clientsStats->GetClientInfo(clientInf);
			auto clientsNs = getNamespace(kClientsStatsNamespace, ctx);
			std::vector<Item> items;
			items.reserve(clientInf.size());
			for (auto& i : clientInf) {
				if (auto query = activities_.QueryForIpConnection(i.connectionId); query) {
					i.currentActivity = std::move(*query);
				}
				ser.Reset();
				i.GetJSON(ser);
				auto& item = items.emplace_back(clientsNs->NewItem(ctx));
				if (!item.Status().ok()) {
					throw item.Status();
				}
				auto err = item.FromJSON(ser.Slice());
				if (!err.ok()) {
					throw err;
				}
			}
			clientsNs->Refill(items, ctx);
		}
	} else if (sysNsName == kReplicationStatsNamespace) {
		if (clusterManager_) {
			std::vector<Item> items;
			WrSerializer ser;
			items.reserve(2);
			std::array<cluster::ReplicationStats, 2> stats;
			stats[0] = clusterManager_->GetAsyncReplicationStats();
			stats[1] = clusterManager_->GetClusterReplicationStats(asyncReplConfig_.GetSource()->sourceId);
			auto replStatsNs = getNamespace(kReplicationStatsNamespace, ctx);
			for (const auto& stat : stats) {
				ser.Reset();
				items.emplace_back(replStatsNs->NewItem(ctx));
				stat.GetJSON(ser);
				auto err = items.back().FromJSON(ser.Slice());
				if (!err.ok()) {
					throw err;
				}
			}
			replStatsNs->Refill(items, ctx);
		}
	}
	return resultLock;
}

void ReindexerImpl::onProfilingConfigLoad() {
	LocalQueryResults qr1, qr2, qr3;
	RdxContext ctx;
	const Query memStatsQuery{kMemStatsNamespace};
	const Query queriesPerfStatsQuery{kQueriesPerfStatsNamespace};
	const Query perfStatsQuery{kPerfStatsNamespace};
	auto err = Delete(Impl(memStatsQuery), qr2, ctx);
	err = Delete(Impl(queriesPerfStatsQuery), qr3, ctx);
	err = Delete(Impl(perfStatsQuery), qr1, ctx);
	(void)err;	// ignore
}

void ReindexerImpl::onEmbeddersConfigLoad() {
	auto err = embeddersCache_->UpdateConfig(configProvider_.GetEmbeddersConfig());
	(void)err;	// ignore
}

Error ReindexerImpl::GetSqlSuggestions(std::string_view sqlQuery, int pos, SQLSuggestions& suggestions, const RdxContext& rdxCtx) {
	std::vector<NamespaceDef> nses;

	// NOLINTBEGIN(rx-perf-lambda-to-std-function-allocation)
	suggestions = SQLSuggester::GetSuggestions(
		sqlQuery, pos,
		[&, this](EnumNamespacesOpts opts) {
			auto err = EnumNamespaces(nses, opts, rdxCtx);
			(void)err;	// ignore
			return nses;
		},
		[&rdxCtx, this](std::string_view ns) {
			auto nsPtr = getNamespaceNoThrow(ns, rdxCtx);
			if (nsPtr) {
				return nsPtr->GetSchemaPtr(rdxCtx);
			}
			return std::shared_ptr<const Schema>();
		});
	// NOLINTEND(rx-perf-lambda-to-std-function-allocation)
	return {};
}

Error ReindexerImpl::GetProtobufSchema(WrSerializer& ser, std::vector<std::string>& namespaces) {
	struct [[nodiscard]] NsInfo {
		std::string nsName, objName;
		TagName nsNumber;
	};

	std::vector<NsInfo> nses;
	nses.reserve(namespaces.size());
	for (const std::string& ns : namespaces) {
		nses.push_back({ns, std::string(), TagName::Empty()});
	}

	ser << "// Autogenerated by reindexer server - do not edit!\n";
	SchemaFieldsTypes fieldsTypes;
	ProtobufSchemaBuilder schemaBuilder(&ser, &fieldsTypes, ObjType::TypePlain);

	const std::string_view kMessage = "message"sv;

	for (auto& ns : nses) {
		std::string nsProtobufSchema;
		Error status = GetSchema(ns.nsName, ProtobufSchemaType, nsProtobufSchema, RdxContext());
		if (!status.ok()) {
			return status;
		}
		ser << "// Message with document schema from namespace " << ns.nsName << "\n";
		ser << nsProtobufSchema;
		std::string_view objName = nsProtobufSchema;
		auto pos1 = objName.find(kMessage);
		if (pos1 != std::string_view::npos) {
			objName = objName.substr(pos1 + kMessage.length() + 1);
			auto pos2 = objName.find(' ');
			if (pos2 != std::string_view::npos) {
				objName = objName.substr(0, pos2);
			}
		} else {
			objName = ns.nsName;
		}
		ns.objName = std::string(objName);
		LocalQueryResults qr;
		{
			const auto q = Query(ns.nsName).Limit(0);
			status = Select(Impl(q), qr, RdxContext());
		}
		if (!status.ok()) {
			return status;
		}
		ns.nsNumber = TagName(qr.getNsNumber(0) + 1);
	}

	ser << "// Possible item schema variants in LocalQueryResults or in ModifyResults\n";
	auto itemsUnion = schemaBuilder.Object(TagName::Empty(), "ItemsUnion", false, [&](ProtobufSchemaBuilder& obj) {
		ser << "oneof item {\n";
		for (auto& ns : nses) {
			obj.Field(ns.nsName, TagName(ns.nsNumber),
					  FieldProps{KeyValueType::Tuple{}, IsArray_False, IsRequired_False, AllowAdditionalProps_False, ns.objName});
		}
		ser << "}\n";
	});
	itemsUnion.End();

	ser << "// The LocalQueryResults message is schema of http API methods response:\n";
	ser << "// - GET api/v1/db/:db/namespaces/:ns/items\n";
	ser << "// - GET/POST api/v1/db/:db/query\n";
	ser << "// - GET/POST api/v1/db/:db/sqlquery\n";
	auto queryResults = schemaBuilder.Object(TagName::Empty(), "QueryResults", false, [](ProtobufSchemaBuilder& obj) {
		obj.Field(kParamItems, kProtoQueryResultsFields.at(kParamItems),
				  FieldProps{KeyValueType::Tuple{}, IsArray_True, IsRequired_False, AllowAdditionalProps_False, "ItemsUnion"});
		obj.Field(kParamNamespaces, kProtoQueryResultsFields.at(kParamNamespaces), FieldProps{KeyValueType::String{}, IsArray_True});
		obj.Field(kParamCacheEnabled, kProtoQueryResultsFields.at(kParamCacheEnabled), FieldProps{KeyValueType::Bool{}});
		obj.Field(kParamExplain, kProtoQueryResultsFields.at(kParamExplain), FieldProps{KeyValueType::String{}});
		obj.Field(kParamTotalItems, kProtoQueryResultsFields.at(kParamTotalItems), FieldProps{KeyValueType::Int{}});
		obj.Field(kParamQueryTotalItems, kProtoQueryResultsFields.at(kParamQueryTotalItems), FieldProps{KeyValueType::Int{}});

		auto columns = obj.Object(kProtoQueryResultsFields.at(kParamColumns), "Columns", false, [](ProtobufSchemaBuilder& obj) {
			obj.Field(kParamName, kProtoColumnsFields.at(kParamName), FieldProps{KeyValueType::String{}});
			obj.Field(kParamWidthPercents, kProtoColumnsFields.at(kParamWidthPercents), FieldProps{KeyValueType::Double{}});
			obj.Field(kParamMaxChars, kProtoColumnsFields.at(kParamMaxChars), FieldProps{KeyValueType::Int{}});
			obj.Field(kParamWidthChars, kProtoColumnsFields.at(kParamWidthChars), FieldProps{KeyValueType::Int{}});
		});
		columns.End();

		obj.Field(kParamColumns, kProtoQueryResultsFields.at(kParamColumns),
				  FieldProps{KeyValueType::Tuple{}, IsArray_True, IsRequired_False, AllowAdditionalProps_False, "Columns"});

		AggregationResult::GetProtobufSchema(obj);
		obj.Field(kParamAggregations, kProtoQueryResultsFields.at(kParamAggregations),
				  FieldProps{KeyValueType::Tuple{}, IsArray_True, IsRequired_False, AllowAdditionalProps_False, "AggregationResults"});
	});
	queryResults.End();

	ser << "// The ModifyResults message is schema of http API methods response:\n";
	ser << "// - PUT/POST/DELETE api/v1/db/:db/namespaces/:ns/items\n";
	auto modifyResults = schemaBuilder.Object(TagName::Empty(), "ModifyResults", false, [](ProtobufSchemaBuilder& obj) {
		obj.Field(kParamItems, kProtoModifyResultsFields.at(kParamItems),
				  FieldProps{KeyValueType::Tuple{}, IsArray_True, IsRequired_False, AllowAdditionalProps_False, "ItemsUnion"});
		obj.Field(kParamUpdated, kProtoModifyResultsFields.at(kParamUpdated), FieldProps{KeyValueType::Int{}});
		obj.Field(kParamSuccess, kProtoModifyResultsFields.at(kParamSuccess), FieldProps{KeyValueType::Bool{}});
	});
	modifyResults.End();

	ser << "// The ErrorResponse message is schema of http API methods response on error condition \n";
	ser << "// With non 200 http status code\n";
	auto errorResponse = schemaBuilder.Object(TagName::Empty(), "ErrorResponse", false, [](ProtobufSchemaBuilder& obj) {
		obj.Field(kParamSuccess, kProtoErrorResultsFields.at(kParamSuccess), FieldProps{KeyValueType::Bool{}});
		obj.Field(kParamResponseCode, kProtoErrorResultsFields.at(kParamResponseCode), FieldProps{KeyValueType::Int{}});
		obj.Field(kParamDescription, kProtoErrorResultsFields.at(kParamDescription), FieldProps{KeyValueType::String{}});
	});
	errorResponse.End();

	ser << "// The TransactionResponse message is schema of http API methods response: \n";
	ser << "// - POST api/v1/db/:db/namespaces/:ns/transactions/begin\n";
	auto beginTxResponse = schemaBuilder.Object(TagName::Empty(), "TransactionResponse", false, [](ProtobufSchemaBuilder& obj) {
		obj.Field(kTxId, kProtoBeginTxResultsFields.at(kTxId), FieldProps{KeyValueType::String{}});
	});
	beginTxResponse.End();

	schemaBuilder.End();
	return {};
}

Error ReindexerImpl::GetReplState(std::string_view nsName, ReplicationStateV2& state, const RdxContext& rdxCtx) noexcept {
	try {
		if (!nsName.empty()) {
			state = getNamespace(nsName, rdxCtx)->GetReplStateV2(rdxCtx);
		} else {
			state.lastLsn = lsn_t();
			state.checksum = 0;
			state.dataCount = 0;
			state.nsVersion = lsn_t();
			auto rlck = nsLock_.RLock(rdxCtx);
			state.clusterStatus = ClusterOperationStatus{clusterStatus_};
		}
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::GetNamespacePresence(std::string_view nsName, NamespacePresence& presence, const RdxContext& rdxCtx) noexcept {
	try {
		// Same order as Open/Close: CreationLock covers storage dir vs map, RLock only the lookup.
		auto nsCreationLock = nsLock_.CreationLock(nsName, rdxCtx);
		{
			auto rlck = nsLock_.RLock(rdxCtx);
			if (auto it = namespaces_.find(nsName); it != namespaces_.end() && it->second) {
				presence = NamespacePresence::Open;
				return {};
			}
		}
		if (storagePath_.empty()) {
			presence = NamespacePresence::Absent;
			return {};
		}
		switch (fs::Stat(fs::JoinPath(storagePath_, nsName))) {
			case fs::StatDir:
				presence = NamespacePresence::ClosedWithStorage;
				return {};
			case fs::StatFile:
				return Error(errSystem, "Namespace is a file, not a directory: {}", nsName);
			case fs::StatNotFound:
				presence = NamespacePresence::Absent;
				return {};
			case fs::StatError:
				return Error(errSystem, "Unable to determine namespace '{}' presence: {}", nsName, strerror(errno));
			default:
				std::abort();
		}
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::SetClusterOperationStatus(std::string_view nsName, const ClusterOperationStatus& status,
											   const RdxContext& rdxCtx) noexcept {
	try {
		if (status.role == ClusterOperationStatus::Role::None && status.leaderId >= 0 && !rdxCtx.IsClusterTargetReplication() &&
			rdxCtx.GetOriginLSN().isEmpty()) {
			return resetClusterOperationStatus(nsName, status.leaderId, rdxCtx);
		}
		return setClusterOperationStatus(nsName, status, rdxCtx);
	} CATCH_AND_RETURN;
}

Error ReindexerImpl::setClusterOperationStatus(std::string_view nsName, const ClusterOperationStatus& status, const RdxContext& ctx) {
	if (auto err = checkReplicationToken(nsName, ctx); !err.ok()) [[unlikely]] {
		return Error(err.code(), "Unable to set cluster operation status for '{}': {}", nsName, err.what());
	}
	if (ctx.IsClusterTargetReplication()) {
		setIsPrimaryFromClusterTargetReplication(nsName, IsPrimary(status.isPrimary), ctx);
	} else if (ctx.GetOriginLSN().isEmpty()) {
		getNamespace(nsName, ctx)->SetClusterOperationStatus(ClusterRoleStatus(status), ctx);
	} else {
		// Namespace ownership, relayed by the RAFT leader.
		getNamespace(nsName, ctx)->SetIsPrimary(IsPrimary(status.isPrimary), ctx, status.sourceServerId);
	}
	return errOK;
}

Error ReindexerImpl::resetClusterOperationStatus(std::string_view nsName, int expectedLeaderId, const RdxContext& ctx) {
	if (nsName.empty()) {
		return Error{errParams, "Namespace name must not be empty when resetting replication role"};
	}
	auto ns{getNamespace(nsName, ctx)};
	if (auto err{configProvider_.CheckAsyncReplicationToken(nsName, ctx.LeaderReplicationToken())}; !err.ok()) [[unlikely]] {
		return Error{err.code(), "Unable to modify cluster operation status for '{}': {}", nsName, err.what()};
	}
	ns->ResetClusterOperationStatus(expectedLeaderId, ctx);
	return errOK;
}

Error ReindexerImpl::GetSnapshot(std::string_view nsName, const SnapshotOpts& opts, Snapshot& snapshot, const RdxContext& rdxCtx) noexcept {
	try {
		getNamespace(nsName, rdxCtx)->GetSnapshot(snapshot, opts, rdxCtx);
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::ApplySnapshotChunk(std::string_view nsName, const SnapshotChunk& ch, const RdxContext& rdxCtx) noexcept {
	try {
		getNamespace(nsName, rdxCtx)->ApplySnapshotChunk(ch, false, rdxCtx);
	} CATCH_AND_RETURN;
	return {};
}

bool ReindexerImpl::isSystemNamespaceNameStrict(std::string_view name) noexcept {
	return std::ranges::find_if(kSystemNsDefs, [name](const NamespaceDef& nsDef) { return iequals(nsDef.name, name); }) !=
		   std::cend(kSystemNsDefs);
}

Error ReindexerImpl::SuggestLeader(const cluster::NodeData& suggestion, cluster::NodeData& response) noexcept {
	try {
		clusterManager_->SuggestLeader(suggestion, response);
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::LeadersPing(const cluster::NodeData& leader) noexcept {
	try {
		clusterManager_->LeadersPing(leader);
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::GetRaftInfo(bool allowTransitState, cluster::RaftInfo& info, const RdxContext& rdxCtx) noexcept {
	try {
		info = clusterManager_->GetRaftInfo(allowTransitState, rdxCtx);
	} CATCH_AND_RETURN;
	return {};
}

Error ReindexerImpl::ClusterControlRequest(const ClusterControlRequestData& request, ClusterControlResponseData& response) noexcept {
	try {
		switch (request.type) {
			case ClusterControlRequestData::Type::ChangeLeader:
				clusterManager_->SetDesiredLeaderId(std::get<SetClusterLeaderCommand>(request.data).leaderServerId, false);
				break;
			case ClusterControlRequestData::Type::ForceElections:
				clusterManager_->ForceElections();
				break;
			case ClusterControlRequestData::Type::ApplyLeaderAsyncReplConfig:
				// Publish the source on unlock before reading it for the leader's stats.
				{
					const RdxContext ctx;
					AsyncReplConfigManager::Lock lck(asyncReplConfig_, ctx);
					asyncReplConfig_.ApplyClusterPart(std::get<ApplyLeaderAsyncReplConfigCommand>(request.data), ctx);
				}
				response.type = request.type;
				response.data = ApplyLeaderAsyncReplConfigCommand{{.config = {}, .sourceId = asyncReplConfig_.GetSource()->sourceId}};
				break;
			case ClusterControlRequestData::Type::GetAsyncReplConfigSource:
				response.type = request.type;
				response.data = GetAsyncReplConfigSourceCommand{*asyncReplConfig_.GetSource()};
				break;
			case ClusterControlRequestData::Type::Empty:
				break;
			default:
				return Error(errParams, "Unknown cluster command request. Command type [{}].", int(request.type));
		}
	} CATCH_AND_RETURN;
	return {};
}

bool ReindexerImpl::storageDirExists(std::string_view nsName) const {
	if (storagePath_.empty()) {
		return false;
	}
	const auto st = fs::Stat(fs::JoinPath(storagePath_, nsName));
	return st == fs::StatDir || st == fs::StatFile;
}

// Storage, created by the failed namespace's creation, would be loaded as the namespace on the next start
void ReindexerImpl::removeCreatedStorage(std::string_view nsName) noexcept {
	try {
		if (storageDirExists(nsName) && fs::RmDirAll(fs::JoinPath(storagePath_, nsName)) < 0) {
			logFmt(LogError, "Unable to remove the storage of '{}' on its creation error: '{}'", nsName, strerror(errno));
		}
	} catch (std::exception& e) {
		logFmt(LogError, "Exception on the storage removal of '{}' on its creation error: '{}'", nsName, e.what());
	}
}

Error ReindexerImpl::addNamespace(const NamespaceDef& nsDef, std::optional<NsReplicationOpts> replOpts, bool* wasCreatedOut,
								  const RdxContext& rdxCtx) noexcept {
	NsCreationLockerT::Locks nsCreationLock;  // In case of error this lock should be destroyed after Namespace pointer
	Namespace::Ptr ns;
	bool storageDirExisted = true;	// Storage is not removed on error, until its absence is checked
	bool nsWasCreated = false;
	auto checkAlreadyExistsLocking = [this, &nsDef](const RdxContext& rdxCtx) {
		auto rlck = nsLock_.RLock(rdxCtx);
		if (namespaces_.find(nsDef.name) != namespaces_.end()) {
			throw Error(errParams, "Namespace '{}' already exists", nsDef.name);
		}
	};
	try {
		checkAlreadyExistsLocking(rdxCtx);

		const bool allowSpecialChars = true;
		if (!validateObjectName(nsDef.name, allowSpecialChars)) {
			return Error(errParams, "Namespace name '{}' contains invalid character. Only alphas, digits,'_' and '-' are allowed",
						 nsDef.name);
		}
		assertrx(clusterManager_);
		ns = std::make_shared<Namespace>(nsDef.name, replOpts.has_value() ? replOpts->tmStateToken : std::optional<int32_t>(),
										 *clusterManager_, bgDeleter_, observers_, embeddersCache_);

		const bool isTemporary = ns->IsTemporary(rdxCtx);
		const bool isSystem = ns->IsSystem(rdxCtx);
		rdxCtx.WithNoWaitSync(isTemporary || isSystem || !clusterManager_->NamespaceIsInClusterConfig(nsDef.name));

		nsCreationLock = nsLock_.CreationLock(nsDef.name, rdxCtx);
		rdxCtx.WithNoWaitSync(true);  // Do not wait sync after nsCreationLock

		storageDirExisted = storageDirExists(nsDef.name);
		// System namespaces restore their stored data before applying the built-in index definitions.
		if (storageDirExisted && !isSystem) {
			return Error(errParams, "Namespace '{}' already exists in storage. Use OpenNamespace to open it", nsDef.name);
		}
		if (nsDef.storage.IsEnabled() && !storagePath_.empty()) {
			checkAlreadyExistsLocking(rdxCtx);

			ns->EnableStorage(storagePath_, nsDef.storage, storageType_, rdxCtx);
			ns->OnConfigUpdated(configProvider_, rdxCtx);
			ns->LoadFromStorage(kStorageLoadingThreads, rdxCtx);
		} else {
			ns->OnConfigUpdated(configProvider_, rdxCtx);
		}

		assertrx_dbg(isSystem || ns->GetItemsCount() == 0);

		const int64_t stateToken = ns->NewItem(rdxCtx).GetStateToken();
		{
			auto wlck = nsLock_.DataWLock(rdxCtx, nsDef.name);

			checkDBClusterRole(nsDef.name, rdxCtx, !isSystem && !isTemporary);
			setReplicatedNsClusterStatus(*ns, rdxCtx);

			auto [it, inserted] = namespaces_.insert({nsDef.name, ns});
			if (!inserted) {
				return Error(errParams, "Namespace '{}' already exists", nsDef.name);
			}
			nsWasCreated = true;
			if (wasCreatedOut) {
				*wasCreatedOut = true;
			}
			// Unlock, when all storage and namespace map operations are done
			nsCreationLock.UnlockIfOwns();

			const lsn_t version = setNsVersion(ns, replOpts, rdxCtx);
			if (!isTemporary) {
				NamespaceDef def;
				def.name = nsDef.name;
				def.storage = nsDef.storage;  // Indexes and schema will be replicated later
				const auto replWard = rdxCtx.BeforeSimpleState(Activity::WaitReplication);
				auto err = observers_.SendUpdate(
					{updates::URType::AddNamespace, it.value()->GetName(RdxContext()), version, rdxCtx.EmitterServerId(), std::move(def),
					 stateToken},
					[&wlck] {
						assertrx(wlck.isClusterLck());
						wlck.unlock();
					},
					rdxCtx);
				if (!err.ok()) {
					return err;
				}
			}
		}
		try {
			rdxCtx.WithNoWaitSync(isTemporary || isSystem);	 // We do not own any locks now and have to use general sync logic
			for (const auto& indexDef : nsDef.indexes) {
				ns->AddIndex(indexDef, rdxCtx);
			}
			if (nsDef.HasSchema()) {
				ns->SetSchema(nsDef.schemaJson, rdxCtx);
			}
		} catch (Error& err) {
			if (rdxCtx.GetOriginLSN().isEmpty() && (err.code() == errWrongReplicationData || err.code() == errForbidden)) {
				if (ns->GetReplStateV2(rdxCtx).clusterStatus.IsReplica()) {
					return Error();	 // In this case we have leader, who concurrently creates indexes and so on
				}
			}
			return err;
		}
	} catch (std::exception& err) {
		if (!nsWasCreated && nsCreationLock.OwnsLock() && !storageDirExisted) {
			removeCreatedStorage(nsDef.name);
		}
		return err;
	}

	return {};
}

void ReindexerImpl::getLeaderDsn(DSN& dsn, unsigned short serverId, const cluster::RaftInfo& info) {
	if (!clusterConfig_ || !clusterManager_->Enabled()) {
		throw Error(errLogic, "Cluster config not set.");
	}
	if (serverId == info.leaderId) {
		dsn = {};
		return;
	}
	for (const auto& node : clusterConfig_->nodes) {
		if (node.serverId == info.leaderId) {
			dsn = node.GetRPCDsn();
			return;
		}
	}
	throw Error(errLogic, "Leader serverId is missing in the config.");
}

template <typename PreReplFunc, typename... Args>
Error ReindexerImpl::shardingConfigReplAction(const RdxContext& ctx, const PreReplFunc& func, Args&&... args) noexcept {
	try {
		auto wlck = nsLock_.DataWLock(ctx, "");
		if (!clusterManager_) {
			return Error();
		}

		const auto replWard = ctx.BeforeSimpleState(Activity::WaitReplication);
		return observers_.SendUpdate(
			std::apply([](auto&&... args) { return UpdateRecord{std::forward<decltype(args)>(args)...}; },
					   func(std::forward<Args>(args)...)),
			[&wlck] {
				assertrx(wlck.isClusterLck());
				wlck.unlock();
			},
			ctx);
	} CATCH_AND_RETURN
}

template <typename... Args>
Error ReindexerImpl::shardingConfigReplAction(const RdxContext& ctx, updates::URType type, Args&&... args) noexcept {
	return shardingConfigReplAction(
		ctx, [&ctx, &type](Args&&... aargs) { return std::make_tuple(type, ctx.EmitterServerId(), std::forward<Args>(aargs)...); },
		std::forward<Args>(args)...);
}

Error ReindexerImpl::saveShardingCfgCandidate(std::string_view config, int64_t sourceId, const RdxContext& ctx) noexcept {
	try {
		auto preReplfunc = [this, &ctx](std::string_view config, int64_t sourceId) {
			cluster::ShardingConfig conf;
			auto err = conf.FromJSON(std::string_view(config));
			if (!err.ok()) {
				throw err;
			}

			const auto& hosts = conf.shards.at(conf.thisShardId);

			auto nodeStats = clusterManager_->GetClusterReplicationStats().nodeStats;
			if (!nodeStats.empty() && nodeStats.size() != hosts.size()) {
				throw Error(errLogic, "Not equal count of dsns in cluster and sharding config. Shard - {}", conf.thisShardId);
			}

			for (const auto& nodeStat : nodeStats) {
				if (auto it = std::find_if(hosts.begin(), hosts.end(), std::bind(&RelaxCompare, _1, nodeStat.dsn)); it == hosts.end()) {
					throw Error(errLogic, "Different sets of DSNs in cluster and sharding config");
				}
			}

			return std::make_tuple(updates::URType::SaveShardingConfig, ctx.EmitterServerId(), std::string(config), sourceId);
		};

		return shardingConfigReplAction(ctx, preReplfunc, config, sourceId);
	} CATCH_AND_RETURN;
}

Error ReindexerImpl::applyShardingCfgCandidate(int64_t sourceId, const RdxContext& ctx) noexcept {
	return shardingConfigReplAction(ctx, updates::URType::ApplyShardingConfig, sourceId);
}

Error ReindexerImpl::resetOldShardingConfig(int64_t sourceId, const RdxContext& ctx) noexcept {
	return shardingConfigReplAction(ctx, updates::URType::ResetOldShardingConfig, sourceId);
}

Error ReindexerImpl::resetShardingConfigCandidate(int64_t sourceId, const RdxContext& ctx) noexcept {
	return shardingConfigReplAction(ctx, updates::URType::ResetCandidateConfig, sourceId);
}

Error ReindexerImpl::rollbackShardingConfigCandidate(int64_t sourceId, const RdxContext& ctx) noexcept {
	return shardingConfigReplAction(ctx, updates::URType::RollbackCandidateConfig, sourceId);
}

}  // namespace reindexer
