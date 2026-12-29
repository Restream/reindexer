#include "asyncstorage.h"
#include "core/storage/storagefactory.h"
#include "tools/catch_and_return.h"
#include "tools/logger.h"
#include "tools/scope_guard.h"

namespace reindexer {

void FlushPerfCounter::lap(Clock::time_point now) noexcept {
	using namespace std::chrono;
	const auto elapsed = duration_cast<seconds>(now - calcStartTime_);
	if (elapsed < seconds(1)) {
		return;
	}
	const bool idle = elapsed >= seconds(2);
	stats_.lastSecCount = idle ? 0 : calcHitCount_;
	stats_.lastSecFlushedUpdatesCount = idle ? 0 : calcFlushedUpdatesCount_;
	stats_.lastSecAvgLatencyUs = stats_.lastSecCount ? uint64_t(calcTime_.count()) / stats_.lastSecCount : 0;
	calcHitCount_ = 0;
	calcTime_ = {};
	calcFlushedUpdatesCount_ = 0;
	calcStartTime_ += elapsed;
}

void FlushPerfCounter::Hit(std::chrono::microseconds latency, uint64_t updates, Clock::time_point now) noexcept {
	lock_guard lck(mtx_);
	lap(now);
	++calcHitCount_;
	calcTime_ += latency;
	calcFlushedUpdatesCount_ += updates;
	const auto us = uint64_t(latency.count());
	stats_.minLatencyUs = stats_.totalCount ? std::min(stats_.minLatencyUs, us) : us;
	stats_.maxLatencyUs = std::max(stats_.maxLatencyUs, us);
	stats_.lastFlushLatencyUs = us;
	stats_.lastFlushedUpdatesCount = updates;
	stats_.totalFlushedUpdatesCount += updates;
	totalTime_ += latency;
	++stats_.totalCount;
}

FlushPerfStat FlushPerfCounter::Get(Clock::time_point now) noexcept {
	lock_guard lck(mtx_);
	lap(now);
	auto result = stats_;
	if (result.totalCount) {
		result.totalAvgLatencyUs = uint64_t(totalTime_.count()) / result.totalCount;
	}
	return result;
}

void FlushPerfCounter::Reset() noexcept {
	lock_guard lck(mtx_);
	totalTime_ = {};
	calcHitCount_ = 0;
	calcTime_ = {};
	calcFlushedUpdatesCount_ = 0;
	calcStartTime_ = Clock::now();
	stats_ = {};
}

void AsyncStorage::Close() {
	lock_guard flushLck(flushMtx_);
	flush(StorageFlushOpts().WithImmediateReopen());

	lock_guard lck(storageMtx_);
	clearUpdates();
	reset();
}

AsyncStorage::AsyncStorage(shared_ptr<datastorage::IDataStorage> storage) : storage_{std::move(storage)}, proxy_(*this) {
	if (!storage_) {
		throw Error(errParams, "Cannot adopt an empty storage");
	}
	curUpdatesChunck_ = createUpdatesCollection();
	updateStatusCache();
}

AsyncStorage::AsyncStorage(const AsyncStorage& o, AsyncStorage::FullLock& storageLock)
	: flushPerf_{o.flushPerf_}, isCopiedNsStorage_{true}, proxy_(*this) {
	if (!storageLock.OwnsThis(o.flushMtx_)) {
		throw Error(errLogic, "Storage must be locked during copying (flush mutex)");
	}
	if (!storageLock.OwnsThis(o.storageMtx_)) {
		throw Error(errLogic, "Storage must be locked during copying (updates mutex)");
	}
	pendingSysRecords_ = o.pendingSysRecords_;
	storage_ = o.storage_;
	path_ = o.path_;
	if (o.WithProxy()) {
		proxy_.SnapshotFrom(o.proxy_);
		withProxy_.store(true, std::memory_order_relaxed);
	}
	forceFlushLimit_.store(o.forceFlushLimit_.load(std::memory_order_relaxed), std::memory_order_relaxed);
	flushChunkSizeBytes_ = o.flushChunkSizeBytes_;
	batchIdCounter_.store(o.batchIdCounter_.load(std::memory_order_relaxed), std::memory_order_relaxed);
	recycled_ = std::move(o.recycled_);
	curUpdatesChunck_ = createUpdatesCollection();
	updateStatusCache();
	// Do not copying lastFlushError_ and reopenTs_, because copied storage does not performs actual writes
}

Error AsyncStorage::Open(datastorage::StorageType storageType, std::string_view nsName, const std::string& path, const StorageOpts& opts) {
	FullLock lck{flushMtx_, storageMtx_};

	throwOnStorageCopy();

	if (storage_) {
		throw Error(errLogic, "Storage already enabled for namespace '{}' on path '{}'", nsName, path_);
	}
	storage_.reset(datastorage::StorageFactory::create(storageType));
	auto err = storage_->Open(path, opts);
	if (err.ok()) {
		path_ = path;
		curUpdatesChunck_ = createUpdatesCollection();
	}
	updateStatusCache();
	return err;
}

void AsyncStorage::Destroy() {
	FullLock lck{flushMtx_, storageMtx_};

	throwOnStorageCopy();

	if (storage_) {
		clearUpdates();
		storage_->Destroy(path_);
		reset();
	}
}

AsyncStorage::Cursor AsyncStorage::GetCursor(StorageOpts& opts) {
	unique_lock lck(storageMtx_);
	throwOnStorageCopy();
	return Cursor(std::move(lck), std::unique_ptr<datastorage::Cursor>(storage_->GetCursor(opts)), *this);
}

AsyncStorage::ConstCursor AsyncStorage::GetCursor(StorageOpts& opts) const {
	unique_lock lck(storageMtx_);
	throwOnStorageCopy();
	return ConstCursor(std::move(lck), std::unique_ptr<datastorage::Cursor>(storage_->GetCursor(opts)));
}

void AsyncStorage::Flush(const StorageFlushOpts& opts) {
	// Flush must be performed in single thread
	lock_guard flushLck(flushMtx_);
	// Ownership transfer (via InheritUpdatesFrom) can defer publishing the enabled flag until the next flush.
	statusCache_.SetEnabled(bool(storage_.get()));
	flush(opts);
}

std::string AsyncStorage::GetPath() const noexcept {
	lock_guard lck(storageMtx_);
	return path_;
}

datastorage::StorageType AsyncStorage::GetType() const noexcept {
	lock_guard lck(storageMtx_);
	if (storage_) {
		return storage_->Type();
	}
	return datastorage::StorageType::LevelDB;
}

void AsyncStorage::InheritUpdatesFrom(AsyncStorage& src, AsyncStorage::FullLock& storageLock) {
	if (!storageLock.OwnsThis(src.flushMtx_) || !storageLock.OwnsThis(src.storageMtx_)) {
		throw Error(errLogic, "Storage must be fully locked during updates inheritance");
	}
	FullLock lck{flushMtx_, storageMtx_};
	if (!isCopiedNsStorage_) {
		throw Error(errLogic, "Updates inheritance is supposed to work with copied storages");
	}
	if (src.storage_) {
		if (src.storage_.get() != storage_.get()) {
			throw Error(errLogic, "Unable to inherit storage updates from another underlying storage");
		}

		// Allocate everything before the write or ownership transfer. A failure must leave src usable.
		std::deque<UpdatesPtrT> inherited;
		auto append = [&inherited](const UpdatesPtrT& updates) {
			if (updates && updates.updatesCount) {
				inherited.emplace_back(datastorage::UpdatesCollection::Ptr{updates}, updates.updatesCount);
			}
		};
		for (const auto& updates : src.finishedUpdateChuncks_) {
			append(updates);
		}
		append(src.curUpdatesChunck_);
		for (const auto& updates : finishedUpdateChuncks_) {
			append(updates);
		}
		auto sysRecords = src.pendingSysRecords_;
		for (const auto& [key, value] : pendingSysRecords_) {
			sysRecords.insert_or_assign(key, value);
		}
		if (!sysRecords.empty()) {
			src.writeSysRecords(sysRecords);
		}

		finishedUpdateChuncks_.swap(inherited);
		const auto inheritedBytes = src.asyncBatchesSize_.load(std::memory_order_relaxed);
		finishedChunksSizeBytes_ += inheritedBytes;
		asyncBatchesSize_.fetch_add(inheritedBytes, std::memory_order_relaxed);
		totalUpdatesCount_.fetch_add(src.totalUpdatesCount_.load(std::memory_order_relaxed), std::memory_order_release);
		pendingSysRecords_.clear();
		src.clearUpdates();
		src.storage_.reset();
		// Do not update lockfree status here to avoid status flickering on ns copying.
	}
	isCopiedNsStorage_ = false;
}

void AsyncStorage::WriteSysRecords(std::span<const SysRecordUpdate> updates) {
	lock_guard lck(storageMtx_);
	stageSysRecords(updates);
	if (!isCopiedNsStorage_) {
		flushPendingSysRecords();
	}
}

void AsyncStorage::WriteSysRecords(std::span<const SysRecordUpdate> updates, Error& deferredError) {
	lock_guard lck(storageMtx_);
	stageSysRecords(updates);
	if (!isCopiedNsStorage_) {
		try {
			flushPendingSysRecords();
		} catch (Error& err) {
			if (deferredError.ok()) {
				deferredError = std::move(err);
			}
		}
	}
}

void AsyncStorage::stageSysRecords(std::span<const SysRecordUpdate> updates) {
	if (!storage_) {
		throw Error(errLogic, "Cannot write system records to a disabled storage");
	}
	// Updating a group must be exception-safe even if copying one of the keys/values fails.
	auto pending = pendingSysRecords_;
	for (const auto& update : updates) {
		pending.insert_or_assign(std::string{update.key}, update.value ? std::optional<std::string>{*update.value} : std::nullopt);
	}
	pendingSysRecords_.swap(pending);
}

Error AsyncStorage::ReadSysRecord(std::string_view key, std::string& value) const noexcept {
	try {
		lock_guard lck(storageMtx_);
		if (auto it = pendingSysRecords_.find(key); it != pendingSysRecords_.end()) {
			if (!isCopiedNsStorage_) {
				return lastFlushError_.ok() ? Error(errLogic, "System record is awaiting a durable write") : lastFlushError_;
			}
			if (!it->second) {
				return Error(errNotFound, "System record was removed from async storage");
			}
			value = *it->second;
			return Error();
		}
		if (!storage_) {
			return Error(errLogic, "Cannot read system records from a disabled storage");
		}
		return storage_->Read(StorageOpts{}.FillCache(), key, value);
	} CATCH_AND_RETURN
}

void AsyncStorage::writeSysRecords(const SysRecordUpdates& updates) {
	if (updates.empty()) {
		return;
	}
	if (!lastFlushError_.ok()) {
		throw lastFlushError_;
	}
	std::unique_ptr<datastorage::UpdatesCollection> batch{storage_->GetUpdatesCollection()};
	for (const auto& [key, value] : updates) {
		if (value) {
			batch->Put(key, *value);
		} else {
			batch->Remove(key);
		}
	}
	try {
		auto err = storage_->Write(StorageOpts{}.Sync(), *batch);
		if (!err.ok()) {
			throw err;
		}
	} catch (const Error& err) {
		scheduleFilesReopen(Error{err});
		throw;
	}
}

void AsyncStorage::flushPendingSysRecords() {
	writeSysRecords(pendingSysRecords_);
	pendingSysRecords_.clear();
}

void AsyncStorage::clearUpdates() {
	proxy_.Clear();
	pendingSysRecords_.clear();
	finishedUpdateChuncks_.clear();
	curUpdatesChunck_.reset();
	recycled_.clear();
	finishedChunksSizeBytes_ = 0;
	asyncBatchesSize_.store(0, std::memory_order_relaxed);
	totalUpdatesCount_.store(0, std::memory_order_release);
	batchIdCounter_.store(0, std::memory_order_release);
}

void AsyncStorage::flush(const StorageFlushOpts& opts) {
	if (isCopiedNsStorage_) {
		return;
	}
	if (!storage_) {
		return;
	}
	UpdatesPtrT uptr;
	try {
		unique_lock lck(storageMtx_);
		if (!lastFlushError_.ok()) {
			if (reopenTs_ > ClockT::now_coarse() && !opts.IsWithImmediateReopen()) {
				throw lastFlushError_;
			}
			tryReopenStorage();
		}
		// Persist pending system metadata before any item batch that may depend on it.
		flushPendingSysRecords();
		if (totalUpdatesCount_.load(std::memory_order_acquire)) {
			const auto start = steady_clock_w::now();
			uint64_t flushed = 0;
			auto recordFlush = MakeScopeGuard([&]() noexcept {
				if (flushed) {
					const auto end = steady_clock_w::now();
					flushPerf_->Hit(std::chrono::duration_cast<std::chrono::microseconds>(end - start), flushed, end);
				}
			});
			auto flushChunk = [this, &lck, &flushed](UpdatesPtrT&& uptr) RX_REQUIRES(storageMtx_) RX_NO_THREAD_SAFETY_ANALYSIS {
				assertrx(lck.owns_lock());
				lck.unlock();

				Error status;
				try {
					status = storage_->Write(StorageOpts(), *uptr);
				} catch (Error& e) {
					status = std::move(e);
				} catch (...) {
					status = Error(errLogic, "Unhandled exception");
				}
				if (!status.ok()) {
					lck.lock();

					const auto& failed = finishedUpdateChuncks_.emplace_front(std::move(uptr));
					const auto size = failed->DataSize();
					finishedChunksSizeBytes_ += size;
					asyncBatchesSize_.fetch_add(size, std::memory_order_relaxed);
					totalUpdatesCount_.fetch_add(failed.updatesCount, std::memory_order_release);
					scheduleFilesReopen(Error(errLogic, "Error write to storage in '{}': {}", path_, status.what()));
					throw lastFlushError_;
				}

				flushed += uptr.updatesCount;
				uptr->Clear();
				uptr.updatesCount = 0;

				lck.lock();
				proxy_.Erase(uptr->Id());
				recycleUpdatesCollection(std::move(uptr));
				// System metadata may have failed while this batch was in flight. Stop before any further item batch.
				flushPendingSysRecords();
			};

			// Flush finished chunks
			while (finishedUpdateChuncks_.size()) {
				uptr = std::move(finishedUpdateChuncks_.front());
				finishedUpdateChuncks_.pop_front();
				const auto size = uptr->DataSize();
				assertrx_dbg(finishedChunksSizeBytes_ >= size);
				finishedChunksSizeBytes_ -= size;
				asyncBatchesSize_.fetch_sub(size, std::memory_order_relaxed);
				totalUpdatesCount_.fetch_sub(uptr.updatesCount, std::memory_order_release);

				flushChunk(std::move(uptr));
			}

			// Flush last chunk
			if (batchingAdvices_.load(std::memory_order_acquire) <= 0) {
				const auto currentUpdates = totalUpdatesCount_.load(std::memory_order_relaxed);
				if (currentUpdates) {
					uptr = std::move(curUpdatesChunck_);
					curUpdatesChunck_ = createUpdatesCollection();
					assertrx_dbg(finishedChunksSizeBytes_ == 0);
					asyncBatchesSize_.store(0, std::memory_order_relaxed);
					totalUpdatesCount_.store(0, std::memory_order_release);

					flushChunk(std::move(uptr));
				}
			}
		}
	} catch (const Error&) {
		if (opts.IsWithIgnoreFlushError()) {
			return;
		}
		throw;
	}
}

bool AsyncStorage::fitsCurrentChunk(std::string_view key, std::optional<std::string_view> value) const noexcept {
	using datastorage::UpdatesCollection;
	const auto size = curUpdatesChunck_->DataSize();
	const auto overhead = value ? UpdatesCollection::kMaxPutOverhead : UpdatesCollection::kMaxRemoveOverhead;
	// The limit may have been reduced while this chunk was active.
	if (size >= flushChunkSizeBytes_ || overhead > flushChunkSizeBytes_ - size) {
		return false;
	}
	const auto remaining = flushChunkSizeBytes_ - size - overhead;
	return key.size() <= remaining && (!value || value->size() <= remaining - key.size());
}

void AsyncStorage::beginNewUpdatesChunk() {
	finishedUpdateChuncks_.emplace_back(std::move(curUpdatesChunck_));
	finishedChunksSizeBytes_ = asyncBatchesSize_.load(std::memory_order_relaxed);
	curUpdatesChunck_ = createUpdatesCollection();
}

AsyncStorage::UpdatesPtrT AsyncStorage::createUpdatesCollection() noexcept {
	UpdatesPtrT ret;
	if (storage_) {
		if (recycled_.size()) {
			ret = std::move(recycled_.back());
			recycled_.pop_back();
		} else {
			ret.reset(storage_->GetUpdatesCollection());
		}
		ret->Id(batchIdCounter_.fetch_add(1, std::memory_order_acq_rel));
	}
	return ret;
}

size_t AsyncStorage::recycledChunksSizeBytes() const noexcept {
	size_t total = 0;
	for (const auto& chunk : recycled_) {
		total += chunk->PeakDataSize();
	}
	return total;
}

void AsyncStorage::recycleUpdatesCollection(AsyncStorage::UpdatesPtrT&& uptr) noexcept {
	assertrx(uptr.updatesCount == 0);
	const auto size = uptr->PeakDataSize();
	if (storage_ && recycled_.size() < kMaxRecycledChunks && size <= kMaxRecycledChunkSizeBytes &&
		size + recycledChunksSizeBytes() <= kMaxRecycledChunksSizeBytes) {
		try {
			recycled_.emplace_back(std::move(uptr));
			// NOLINTBEGIN(bugprone-empty-catch)
		} catch (...) {
			assertrx_dbg(false);
		}
		// NOLINTEND(bugprone-empty-catch)
		return;
	}
	uptr.reset();
}

void AsyncStorage::tryReopenStorage() {
	throwOnStorageCopy();
	if (!lastFlushError_.ok()) {
		auto err = storage_->Reopen();
		if (!err.ok()) {
			logFmt(LogInfo, "Atempt to reopen storage for '{}' failed: {}", path_, err.what());
			scheduleFilesReopen(std::move(lastFlushError_));
			throw lastFlushError_;
		}
		logFmt(LogInfo, "Storage was reopened for '{}'", path_);
		setLastFlushError(Error());
		reopenTs_ = TimepointT();
	}
}

}  // namespace reindexer
