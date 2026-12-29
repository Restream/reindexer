#include "namespace.h"
#include <functional>
#include "bgnamespacedeleter.h"
#include "core/namespace/float_vectors_indexes.h"
#include "core/querystat.h"
#include "snapshot/snapshothandler.h"
#include "snapshot/snapshotrecord.h"
#include "tools/flagguard.h"
#include "tools/fsops.h"
#include "tools/logger.h"
#include "tools/scope_guard.h"

namespace reindexer {

static int64_t ElapsedUs(system_clock_w::time_point from, system_clock_w::time_point to) noexcept {
	return std::chrono::duration_cast<std::chrono::microseconds>(to - from).count();
}

void Namespace::CommitTransaction(LocalTransaction& tx, LocalQueryResults& result, const NsContext& ctx) {
	auto nsl = atomicLoadMainNs();
	const bool enablePerfCounters = nsl->enablePerfCounters_.load(std::memory_order_relaxed);
	if (enablePerfCounters) {
		txStatsCounter_.Count(tx);
	}
	bool wasCopied = false;	 // NOLINT(*deadcode.DeadStores)
	auto params = longTxLoggingParams_.load(std::memory_order_relaxed);
	QueryStatCalculator statCalculator(long_actions::MakeLogger(tx, params, wasCopied), params.thresholdUs >= 0);

	PerfStatCalculatorMT txCommitCalc(commitStatsCounter_, enablePerfCounters);
	// Iteration-scoped locks and counters point into *nsl: it is replaced only before they are created or between iterations
	for (;; nsl = atomicLoadMainNs()) {
		if (!needNamespaceCopy(nsl, tx)) {
			break;
		}
		const auto calcStart = system_clock_w::now();
		auto clonerLck = statCalculator.CreateLock<contexted_unique_lock>(clonerMtx_, ctx.rdxContext);

		nsl = ns_;
		auto nslName = nsl->GetName(ctx.rdxContext);
		if (!(needNamespaceCopy(nsl, tx) &&
			  (tx.GetSteps().size() >= static_cast<uint32_t>(txSizeToAlwaysCopy_.load(std::memory_order_relaxed)) ||
			   isExpectingSelectsOnNamespace(nsl, ctx)))) {
			break;
		}

		CounterGuardAIR32 cg(nsl->cancelCommitCnt_);
		const auto tmStart = system_clock_w::now();
		system_clock_w::time_point tmAwaitIdleStart, tmCopyStart, tmCommitStart, tmOptimizeStart, tmWarmupStart, tmWarmupEnd;
		auto nsRlck = statCalculator.CreateLock(*nsl, &NamespaceImpl::rLock, ctx.rdxContext);
		try {
			if (nsl->checkWriteAdmission(ctx.rdxContext, true)) {
				auto name = nsl->name_;
				// Drop both locks before the wait. Leader initial sync deadlocks otherwise: a non-tx snapshot
				// chunk takes exclusive dataWLock, and a tx chunk enters this CommitTransaction and takes clonerMtx_.
				cg.Reset();
				nsRlck.unlock();
				clonerLck.unlock();
				nsl->locker_.Syncer().AwaitInitialSync(name, ctx.rdxContext);
				continue;
			}
		} catch (const Error& e) {
			cg.Reset();
			if (nsRlck.owns_lock()) {
				nsRlck.unlock();
			}
			if (clonerLck.owns_lock()) {
				clonerLck.unlock();
			}
			if (e.code() != errNamespaceInvalidated) {
				throw;
			}
			std::this_thread::yield();
			continue;
		}

		// Must outlive calc: after the publication calc counts into nsCopy, which a concurrent copying tx may replace
		NamespaceImpl::Ptr nsCopy;
		PerfStatCalculatorMT calc(nsl->updatePerfCounter_, calcStart, enablePerfCounters);
		PerfStatCalculatorMT nsCopyCalc(copyStatsCounter_, enablePerfCounters);
		calc.LockHit();
		logFmt(LogTrace, "Namespace::CommitTransaction creating copy for ({})", nslName);
		hasCopy_.store(true, std::memory_order_release);
		auto copyGuard = MakeScopeGuard([this]() noexcept { hasCopy_.store(false, std::memory_order_release); });
		try {
			tx.ValidatePK(nsl->pkFields());

			using StorageLock = decltype(statCalculator)::LoggableLock<AsyncStorage::FullLock>;
			auto storageLock = nsl->storage_.LockForCopy<StorageLock>(statCalculator);

			// Await background optimization. It's already canceled by cancelCommitCnt_ at this moment
			tmAwaitIdleStart = system_clock_w::now();
			nsl->indexOptimizer_.AwaitIdle(ctx.rdxContext);
			tmCopyStart = system_clock_w::now();

			auto lvectorIndexes = nsl->getVectorIndexes();
			nsCopy.reset(new NamespaceImpl(*nsl, !lvectorIndexes.empty() ? tx.CalculateNewCapacity(nsl->itemsCount()) : nsl->itemsCount(),
										   storageLock));
			cg.Reset();
			nsCopyCalc.HitManualy();
			NsContext nsCtx(ctx);
			nsCtx.isCopiedNsRequest = true;
			tmCommitStart = system_clock_w::now();
			nsCopy->CommitTransaction(tx, result, nsCtx, statCalculator);
			tmOptimizeStart = system_clock_w::now();
			nsCopy->optimizeIndexes(nsCtx);
			tmWarmupStart = system_clock_w::now();
			nsCopy->warmupFtIndexes();
			tmWarmupEnd = system_clock_w::now();

			// Lock the private copy without a cancellation point. Once published, it must block writers until CommitTx is queued.
			const RdxContext publishCtx;
			auto copyRlck = nsCopy->rLock(publishCtx);

			// Record writes may fail before ownership is transferred. Keep the source namespace alive in that case.
			nsCopy->storage_.InheritUpdatesFrom(nsl->storage_, storageLock);

			calc.SetCounter(nsCopy->updatePerfCounter_);
			nsl->markReadOnly();
			auto replacedNs = atomicExchangeMainNs(nsCopy);
			assertrx_dbg(replacedNs == nsl);
			bgDeleter_.Add(std::move(replacedNs));
			wasCopied = true;  // NOLINT(*deadcode.DeadStores)
			hasCopy_.store(false, std::memory_order_release);
			// A replication failure may arrive after beforeWait releases clonerMtx_ and another copy starts.
			copyGuard.Disable();
			if (!nsCopy->isTemporary() && !nsCtx.IsInSnapshot()) {
				const auto replWard = ctx.rdxContext.BeforeSimpleState(Activity::WaitReplication);
				const auto beforeWait = [&]() RX_NO_THREAD_SAFETY_ANALYSIS {
					storageLock.unlock();
					nsRlck.unlock();
					copyRlck.unlock();
					clonerLck.unlock();
				};
				updates::UpdateRecord commit{updates::URType::CommitTx, nsCopy->name_, nsCopy->wal_.LastLSN(), nsCopy->repl_.nsVersion,
											 ctx.EmitterServerId()};
				auto err = nsCopy->observers_.SendUpdate(std::move(commit), std::cref(beforeWait), ctx.rdxContext);
				if (!err.ok()) {
					throw Error(errUpdateReplication, err.what());
				}
			}
		} catch (Error& e) {
			logFmt(LogInfo, "Namespace::CommitTransaction copying tx for ({}) was terminated by exception:'{}'", nslName, e.what());
			calc.Disable();
			result.Clear();
			throw;
		} catch (...) {
			logFmt(LogInfo, "Namespace::CommitTransaction copying tx for ({}) was terminated by unknown exception", nslName);
			calc.Disable();
			result.Clear();
			throw;
		}
		logFmt(LogInfo,
			   "Namespace::CommitTransaction copying tx for ({}) has succeed, total time: {} us, await locks: {} us, "
			   "await idle: {} us, copy time: {} us, commit transaction: {} us, optimize indexes: {} us, warmup ft indexes: {} us",
			   nslName, ElapsedUs(tmStart, system_clock_w::now()), ElapsedUs(tmStart, tmAwaitIdleStart),
			   ElapsedUs(tmAwaitIdleStart, tmCopyStart), ElapsedUs(tmCopyStart, tmCommitStart), ElapsedUs(tmCommitStart, tmOptimizeStart),
			   ElapsedUs(tmOptimizeStart, tmWarmupStart), ElapsedUs(tmWarmupStart, tmWarmupEnd));
		if (clonerLck.owns_lock()) {
			nsRlck.unlock();
			clonerLck.unlock();
			statCalculator.LogFlushDuration(nsCopy->storage_, &AsyncStorage::TryForceFlush);
		} else {
			statCalculator.LogFlushDuration(getMainNs()->storage_, &AsyncStorage::TryForceFlush);
		}
		return;
	}
	nsFuncWrapper<&NamespaceImpl::CommitTransaction>(tx, result, ctx, statCalculator);
}

NamespacePerfStat Namespace::GetPerfStat(const RdxContext& ctx) {
	NamespacePerfStat stats = nsFuncWrapper<&NamespaceImpl::GetPerfStat>(ctx);
	stats.transactions = txStatsCounter_.Get();
	auto copyStats = copyStatsCounter_.Get<PerfStat>();
	stats.transactions.totalCopyCount = copyStats.totalHitCount;
	stats.transactions.minCopyTimeUs = copyStats.minTimeUs;
	stats.transactions.maxCopyTimeUs = copyStats.maxTimeUs;
	stats.transactions.avgCopyTimeUs = copyStats.totalAvgTimeUs;
	auto commitStats = commitStatsCounter_.Get<PerfStat>();
	stats.transactions.totalCount = commitStats.totalHitCount;
	stats.transactions.minCommitTimeUs = commitStats.minTimeUs;
	stats.transactions.maxCommitTimeUs = commitStats.maxTimeUs;
	stats.transactions.avgCommitTimeUs = commitStats.totalAvgTimeUs;
	return stats;
}

void Namespace::ApplySnapshotChunk(const SnapshotChunk& ch, bool isInitialLeaderSync, const RdxContext& ctx) {
	if (!ch.IsTx() || ch.IsShallow() || !ch.IsWAL()) {
		nsFuncWrapper<&NamespaceImpl::ApplySnapshotChunk>(ch, isInitialLeaderSync, ctx);
	} else {
		SnapshotTxHandler handler(*this);
		handler.ApplyChunk(ch, isInitialLeaderSync, ctx);
	}

	if (ch.IsLastChunk() && (ch.IsShallow() || !ch.IsWAL())) {
		ns_->RebuildFreeItemsStorage(ctx);
	}
}

bool Namespace::needNamespaceCopy(const NamespaceImpl::Ptr& ns, const LocalTransaction& tx) const noexcept {
	auto stepsCount = tx.GetSteps().size();
	auto startCopyPolicyTxSize = static_cast<uint32_t>(startCopyPolicyTxSize_.load(std::memory_order_relaxed));
	auto copyPolicyMultiplier = static_cast<uint32_t>(copyPolicyMultiplier_.load(std::memory_order_relaxed));
	auto txSizeToAlwaysCopy = static_cast<uint32_t>(txSizeToAlwaysCopy_.load(std::memory_order_relaxed));
	return ((stepsCount >= startCopyPolicyTxSize) && (ns->GetItemsCapacity() <= copyPolicyMultiplier * stepsCount)) ||
		   (stepsCount >= txSizeToAlwaysCopy);
}

bool Namespace::isExpectingSelectsOnNamespace(const NamespaceImpl::Ptr& ns, const NsContext& ctx) {
	// Some kind of heuristic: if there were no selects on this namespace yet and no one awaits read lock for it, probably we do not have to
	// copy it. Improves scenarios, when user wants to fill namespace before any selections.
	// It would be more optimal to acquire lock here and pass it further to the transaction, but this case is rare, so trying to not make it
	// complicated.
	if (ns->hadSelects() || !ns->isNotLocked(ctx.rdxContext)) {
		return true;
	}
	std::this_thread::yield();
	if (!ns->hadSelects()) {
		const bool enableTxHeuristic = !std::getenv("REINDEXER_NOTXHEURISTIC");
		return enableTxHeuristic;
	}
	return false;
}

void Namespace::doRename(const Namespace::Ptr& dst, std::string_view newName, const std::string& storagePath,
						 const std::function<void(std::function<void()>)>& replicateCb, const RdxContext& ctx) {
	auto srcNsName = GetName(ctx);
	logFmt(LogInfo, "[rename] Trying to rename namespace '{}'...", srcNsName);
	// Temporary namespace without origin LSN may be renamed by leader's initial sync only
	const bool isLeaderInitialSync = isTmpNamespaceName(srcNsName) && ctx.GetOriginLSN().isEmpty();
	auto checkRenameRole = [isLeaderInitialSync, &ctx](const NamespaceImpl& ns) {
		if (isLeaderInitialSync) {
			ns.checkLeaderInitialSyncRole();
		} else {
			ns.checkClusterRole(ctx);
		}
	};
	std::string dbpath;
	const auto flushOpts = StorageFlushOpts().WithImmediateReopen();

	auto lck = nsFuncWrapper<&NamespaceImpl::dataWLock>(ctx, true);
	auto srcNsPtr = atomicLoadMainNs();
	auto& srcNs = *srcNsPtr;
	logFmt(LogInfo, "[rename] Performing double check for data awaiting flush ({})...", srcNsName);
	srcNs.storage_.Flush(flushOpts);  // Repeat flush, to raise any disk errors before attempt to close storage
	auto storageStatus = srcNs.storage_.GetStatusCached();
	if (!storageStatus.err.ok()) [[unlikely]] {
		throw Error(storageStatus.err.code(), "Unable to flush storage before rename: {}", storageStatus.err.what());
	}
	logFmt(LogInfo, "[rename] All data in '{}' were flushed successfully", srcNsName);
	NamespaceName newNameObj;
	NamespaceImpl::Locker::WLockT dstLck;
	NamespaceImpl::Ptr dstNs;
	if (dst) {
		while (true) {
			try {
				dstNs = dst->awaitMainNs(ctx);
				dstLck = dstNs->dataWLock(ctx, true);
				break;
			} catch (const Error& e) {
				if (e.code() != errNamespaceInvalidated) {
					throw;
				} else {
					std::this_thread::yield();
				}
			}
		}
		checkRenameRole(*dstNs);
		dbpath = dstNs->storage_.GetPath();
		newNameObj = dstNs->name_;
	} else if (newName.empty()) [[unlikely]] {
		throw Error(errParams, "Unable to rename {}: new name can not be empty", srcNs.name_);
	} else if (iequals(newName, srcNs.name_)) {
		return;
	} else {
		newNameObj = NamespaceName(newName);
	}

	checkRenameRole(srcNs);

	if (dbpath.empty()) {
		dbpath = fs::JoinPath(storagePath, newNameObj);
	} else {
		dstNs->storage_.Destroy();
	}

	const auto srcDbpath = srcNs.storage_.GetPath();
	const bool requiresStorageMove = (srcNs.storage_.IsValid() && srcDbpath != dbpath);
	auto storageType = datastorage::StorageType::LevelDB;
	if (requiresStorageMove) {
		if (storagePath.empty()) [[unlikely]] {
			throw Error(errParams, "Unable to rename {}: namespace storage is active, but DB's storage path is empty", srcNs.name_);
		}
		storageType = srcNs.storage_.GetType();
		srcNs.storage_.Close();
		if (fs::RmDirAll(dbpath) != 0 && errno != ENOENT) [[unlikely]] {
			logFmt(LogError, "Failed to remove directory '{}', error: '{}'", dbpath, strerror(errno));
		}
		int renameRes = fs::Rename(srcDbpath, dbpath);
		if (renameRes < 0) {
			if (dst) {
				assertrx(dstLck.owns_lock());
				dstLck.unlock();
			}
			auto err = srcNs.storage_.Open(storageType, srcNs.name_, srcDbpath, srcNs.storageOpts_);
			if (!err.ok()) [[unlikely]] {
				logFmt(LogError, "Unable to reopen storage after unsuccessfully renaming: {}", err.whatStr());
			}
			throw Error(errParams, "Unable to rename '{}' to '{}'", srcDbpath, dbpath);
		}
	}

	if (dst) {
		logFmt(LogInfo, "[rename] Rename namespace '{}' to '{}'", srcNs.name_, dstNs->name_);
		srcNs.name_ = dstNs->name_;
		if (isTmpNamespaceName(srcNsName)) {
			dstNs->markOverwrittenByForceSync();
		} else {
			dstNs->markOverwrittenByUser();
		}
		assertrx(dstLck.owns_lock());
		dstLck.unlock();
	} else {
		logFmt(LogInfo, "[rename] Rename namespace '{}' to '{}'", srcNs.name_, newNameObj);
		srcNs.name_ = std::move(newNameObj);
	}
	srcNs.indexRegistry_.RenamePayloadType(srcNs.name_);
	logFmt(LogInfo, "[tm:{}]:{}: Rename done. TagsMatcher: {{ state_token: {:#08x}, version: {} }}", srcNs.name_, srcNs.wal_.GetServer(),
		   srcNs.tagsMatcher().stateToken(), srcNs.tagsMatcher().version());

	if (requiresStorageMove) {
		logFmt(LogInfo, "[rename] Storage was moved from '{}' to '{}'", srcDbpath, dbpath);
		auto status = srcNs.storage_.Open(storageType, srcNs.name_, dbpath, srcNs.storageOpts_);
		logFmt(LogInfo, "[rename] Storage status on '{}': {}", dbpath, status.ok() ? "OK" : status.what());
		if (!status.ok()) [[unlikely]] {
			srcNs.storage_.Close();
			throw status;
		}
	}

	if (replicateCb) {
		replicateCb([&lck] {
			assertrx(lck.isClusterLck());
			lck.unlock();
		});
	}
}

}  // namespace reindexer
