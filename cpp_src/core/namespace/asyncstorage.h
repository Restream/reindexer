#pragma once

#include <chrono>
#include <deque>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include "core/storage/idatastorage.h"
#include "core/storage/sys_record_update.h"
#include "estl/fast_hash_map.h"
#include "estl/h_vector.h"
#include "estl/lock.h"
#include "estl/marked_mutex.h"
#include "estl/multi_unique_lock.h"
#include "estl/mutex.h"
#include "estl/shared_mutex.h"
#include "estl/tagged_mutex.h"
#include "namespacestat.h"
#include "tools/assertrx.h"
#include "tools/clock.h"
#include "tools/flagguard.h"
#include "tools/stringstools.h"

namespace reindexer_tests {
class NamespaceStorageTestAccess;
}

namespace reindexer {

class [[nodiscard]] StorageFlushOpts {
public:
	StorageFlushOpts& WithImmediateReopen(bool v = true) noexcept {
		opts_ = v ? opts_ | kOptTypeImmediateReopen : opts_ & ~(kOptTypeImmediateReopen);
		return *this;
	}
	bool IsWithImmediateReopen() const noexcept { return opts_ & kOptTypeImmediateReopen; }
	StorageFlushOpts& WithIgnoreFlushError(bool v = true) noexcept {
		opts_ = v ? opts_ | kOptTypeIgnoreFlushError : opts_ & ~(kOptTypeIgnoreFlushError);
		return *this;
	}
	bool IsWithIgnoreFlushError() const noexcept { return opts_ & kOptTypeIgnoreFlushError; }

private:
	enum [[nodiscard]] OptType {
		kOptTypeImmediateReopen = 0x1,
		kOptTypeIgnoreFlushError = 0x2,
	};

	uint8_t opts_ = 0;
};

class [[nodiscard]] FlushPerfCounter {
public:
	using Clock = steady_clock_w;
	void Hit(std::chrono::microseconds latency, uint64_t updates, Clock::time_point now) noexcept;
	FlushPerfStat Get(Clock::time_point now = Clock::now()) noexcept;
	void Reset() noexcept;

private:
	void lap(Clock::time_point now) noexcept RX_REQUIRES(mtx_);

	mutex mtx_;
	std::chrono::microseconds totalTime_ RX_GUARDED_BY(mtx_){0};
	size_t calcHitCount_ RX_GUARDED_BY(mtx_) = 0;
	std::chrono::microseconds calcTime_ RX_GUARDED_BY(mtx_){0};
	size_t calcFlushedUpdatesCount_ RX_GUARDED_BY(mtx_) = 0;
	Clock::time_point calcStartTime_ RX_GUARDED_BY(mtx_) = Clock::now();
	FlushPerfStat stats_ RX_GUARDED_BY(mtx_);
};

class [[nodiscard]] AsyncStorage {
	using Mutex = MarkedMutex<mutex, MutexMark::AsyncStorage>;
	using FlushMutex = TaggedMutex<Mutex, 0>;
	using StorageMutex = TaggedMutex<Mutex, 1>;
	friend class reindexer_tests::NamespaceStorageTestAccess;

public:
	static constexpr uint32_t kLimitToAdviceBatching = 1000;
	static constexpr auto kStorageReopenPeriod = std::chrono::seconds(15);
	constexpr static uint32_t kFlushChunckSize = 11000;

	using AdviceGuardT = CounterGuardAIRL32;
	using ClockT = system_clock_w;
	using TimepointT = ClockT::time_point;
	using FullLock = DoubleUniqueLock<FlushMutex, StorageMutex>;

	struct [[nodiscard]] Status {
		bool isEnabled = false;
		Error err;
	};

	struct [[nodiscard]] BatchStats {
		size_t bytes;
		size_t updates;
	};

	class [[nodiscard]] ConstCursor {
	public:
		ConstCursor(unique_lock<StorageMutex>&& lck, std::unique_ptr<datastorage::Cursor>&& c) noexcept
			: lck_(std::move(lck)), c_(std::move(c)) {
			assertrx(lck_.owns_lock());
			assertrx(c_);
		}
		datastorage::Cursor* operator->() noexcept { return c_.get(); }

	protected:
		// NOTE: Cursor owns unique storage lock. I.e. nobody is able to read stroage or write into it, while cursor exists.
		// Currently the only place, where it matter is EnumMeta method. However, we should to consider switching to shared_mutex, if
		// the number of such concurrent Cursors will grow.
		unique_lock<StorageMutex> lck_;
		std::unique_ptr<datastorage::Cursor> c_;
	};

	class [[nodiscard]] Cursor : public ConstCursor {
	public:
		Cursor(unique_lock<StorageMutex>&& lck, std::unique_ptr<datastorage::Cursor>&& c, AsyncStorage& storage) noexcept
			: ConstCursor(std::move(lck), std::move(c)), storage_(&storage) {}

		void RemoveThisKey(const StorageOpts& opts) {
			assertStorageLock();
			storage_->modifySync<ModifyOp::Remove>(opts, ConstCursor::c_->Key());
		}

	private:
		void assertStorageLock() const noexcept RX_ASSERT_CAPABILITY(storage_->storageMtx_) {
			assertrx(lck_.owns_lock() && lck_.mutex() == &storage_->storageMtx_);
		}

		AsyncStorage* storage_ = nullptr;
	};

	AsyncStorage() : proxy_(*this) {}
	/** @brief Adopts an already opened backend. */
	explicit AsyncStorage(shared_ptr<datastorage::IDataStorage> storage);
	AsyncStorage(const AsyncStorage& o, AsyncStorage::FullLock& storageLock);

	/** @brief Locks a source storage for an unpublished namespace copy; Lock may wrap FullLock to measure acquisition time. */
	template <typename Lock = FullLock, typename... Args>
	Lock LockForCopy(Args&&... args) RX_ACQUIRE(flushMtx_, storageMtx_) {
		static_assert(std::is_base_of_v<FullLock, Lock>);
		return Lock{flushMtx_, storageMtx_, std::forward<Args>(args)...};
	}

	Error Open(datastorage::StorageType storageType, std::string_view nsName, const std::string& path, const StorageOpts& opts)
		RX_REQUIRES(!flushMtx_, !storageMtx_);
	void Destroy() RX_REQUIRES(!flushMtx_, !storageMtx_);
	Cursor GetCursor(StorageOpts& opts);
	ConstCursor GetCursor(StorageOpts& opts) const;
	/**
	 * @brief Attempts an immediate write of a regular key; queues it for namespace copies or on storage errors.
	 * @note Namespace system metadata must use WriteSysRecords to preserve write ordering and propagate durability errors.
	 */
	void WriteSync(const StorageOpts& opts, std::string_view key, std::string_view value) {
		lock_guard lck(storageMtx_);
		modifySync<ModifyOp::Write>(opts, key, value);
	}
	// Tries to remove synchronously, hovewer will perform an async deletion for copied namespace and in case of storage errors
	void RemoveSync(const StorageOpts& opts, std::string_view key) {
		lock_guard lck(storageMtx_);
		modifySync<ModifyOp::Remove>(opts, key);
	}

	void Remove(std::string_view key) {
		lock_guard lck(storageMtx_);
		modifyAsync<ModifyOp::Remove>(key);
	}

	void Write(std::string_view key, std::string_view data) {
		lock_guard lck(storageMtx_);
		modifyAsync<ModifyOp::Write>(key, data);
	}

	/**
	 * @brief Writes namespace system metadata atomically with Sync.
	 * System keys (indexes, schema, tags matcher, replication state and migration status) must only be modified through this API.
	 * Failed updates remain pending; known storage errors are propagated without retrying or reopening here. Flush reopens storage
	 * and persists pending system records before further item batches. Metadata writes may run alongside item-batch writes.
	 * In an unpublished copy, system records are staged until InheritUpdatesFrom durably commits them, before transferring ownership.
	 */
	void WriteSysRecords(std::span<const SysRecordUpdate>) RX_REQUIRES(!storageMtx_);
	/**
	 * @brief Performs the same Sync write, recording its first failure so an applied namespace mutation can finish replication.
	 * Queueing failures still throw. Once queued, failed metadata remains ahead of dependent item batches until Flush succeeds.
	 * The caller must report deferredError after completing the mutation.
	 */
	void WriteSysRecords(std::span<const SysRecordUpdate>, Error& deferredError) RX_REQUIRES(!storageMtx_);

	/** @brief Reads persisted system metadata in live storage, staged metadata in a copy; failed durable writes remain errors. */
	Error ReadSysRecord(std::string_view key, std::string& value) const noexcept RX_REQUIRES(!storageMtx_);

	Error Read(const StorageOpts& opts, std::string_view key, std::string& value) const {
		auto [proxyValue, err] = proxy_.Find(key);
		if (!err.ok()) {
			return err;
		}
		if (proxyValue) {
			value = std::move(*proxyValue);
			return err;
		}

		lock_guard lck(storageMtx_);
		if (storage_) {
			return storage_->Read(opts, key, value);
		}
		return Error();
	}
	void Close() RX_REQUIRES(!flushMtx_, !storageMtx_);
	void Flush(const StorageFlushOpts& opts) RX_REQUIRES(!flushMtx_, !storageMtx_);
	void TryForceFlush() RX_REQUIRES(!flushMtx_, !storageMtx_) {
		const auto forceFlushLimit = forceFlushLimit_.load(std::memory_order_relaxed);
		if (forceFlushLimit && totalUpdatesCount_.load(std::memory_order_acquire) >= forceFlushLimit) {
			// Flush must be performed in single thread
			lock_guard flushLck(flushMtx_);
			if (totalUpdatesCount_.load(std::memory_order_acquire) >= forceFlushLimit) {
				flush(StorageFlushOpts().WithIgnoreFlushError());
			}
		}
	}
	bool IsValid() const noexcept {
		lock_guard lck(storageMtx_);
		return storage_.get();
	}
	Status GetStatusCached() const noexcept { return statusCache_.GetStatus(); }
	std::string GetPathCached() const noexcept { return statusCache_.GetPath(); }
	std::string GetPath() const noexcept;
	datastorage::StorageType GetType() const noexcept;
	void InheritUpdatesFrom(AsyncStorage& src, AsyncStorage::FullLock& storageLock) RX_REQUIRES(src.flushMtx_, src.storageMtx_);
	AdviceGuardT AdviceBatching() noexcept { return AdviceGuardT(batchingAdvices_); }
	void SetForceFlushLimit(uint32_t limit) noexcept { forceFlushLimit_.store(limit, std::memory_order_relaxed); }

	void SetFlushChunkSizeBytes(size_t limit) noexcept RX_REQUIRES(!storageMtx_) {
		lock_guard lck(storageMtx_);
		flushChunkSizeBytes_ = limit;
	}

	void WithProxy(bool withProxy) noexcept {
		withProxy_ = withProxy;
		if (!withProxy) {
			proxy_.Clear();
		}
	}
	bool WithProxy() const noexcept { return withProxy_; }
	size_t GetProxyMemStat() const noexcept { return proxy_.AllocatedSize(); }
	BatchStats GetBatchStats() const noexcept {
		const auto updates = totalUpdatesCount_.load(std::memory_order_acquire);
		return {updates ? asyncBatchesSize_.load(std::memory_order_relaxed) : 0, updates};
	}
	FlushPerfStat GetFlushPerfStat() const noexcept { return flushPerf_->Get(); }
	void ResetPerfStat() noexcept { flushPerf_->Reset(); }

private:
	enum class [[nodiscard]] ModifyOp { Write, Remove };
	constexpr static uint32_t kMaxRecycledChunks = 3;
	constexpr static size_t kMaxRecycledChunkSizeBytes = 8 * 1024 * 1024;
	constexpr static size_t kMaxRecycledChunksSizeBytes = 16 * 1024 * 1024;
	class [[nodiscard]] UpdatesPtrT : public datastorage::UpdatesCollection::Ptr {
	public:
		using BaseT = datastorage::UpdatesCollection::Ptr;

		UpdatesPtrT() = default;
		UpdatesPtrT(BaseT&& p, uint32_t cnt) noexcept : BaseT(std::move(p)), updatesCount(cnt) {}
		UpdatesPtrT(const UpdatesPtrT&) = delete;
		// NOLINTNEXTLINE (bugprone-use-after-move)
		UpdatesPtrT(UpdatesPtrT&& o) noexcept : BaseT(std::move(o)), updatesCount(o.updatesCount) { o.updatesCount = 0; }
		UpdatesPtrT& operator=(const UpdatesPtrT&) = delete;
		UpdatesPtrT& operator=(UpdatesPtrT&& o) noexcept {
			if (this != &o) {
				BaseT::operator=(std::move(o));
				// NOLINTNEXTLINE (bugprone-use-after-move)
				updatesCount = o.updatesCount;
				o.updatesCount = 0;
			}
			return *this;
		}

		template <typename P>
		void reset(P* p) noexcept {
			BaseT::reset(p);
			updatesCount = 0;
		}
		void reset() noexcept {
			BaseT::reset();
			updatesCount = 0;
		}

		uint32_t updatesCount = 0;
	};

	using SysRecordUpdates = std::map<std::string, std::optional<std::string>, std::less<>>;
	void stageSysRecords(std::span<const SysRecordUpdate>) RX_REQUIRES(storageMtx_);
	void writeSysRecords(const SysRecordUpdates&) RX_REQUIRES(storageMtx_);
	void flushPendingSysRecords() RX_REQUIRES(storageMtx_);
	void clearUpdates() RX_REQUIRES(flushMtx_, storageMtx_);
	void flush(const StorageFlushOpts& opts) RX_REQUIRES(flushMtx_, !storageMtx_);
	void beginNewUpdatesChunk() RX_REQUIRES(storageMtx_);
	bool fitsCurrentChunk(std::string_view key, std::optional<std::string_view> value) const noexcept RX_REQUIRES(storageMtx_);

	template <ModifyOp op>
	void modifyAsyncImpl(std::string_view k, std::optional<std::string_view> v = std::nullopt) RX_REQUIRES(storageMtx_) {
		if constexpr (op == ModifyOp::Write) {
			// NOLINTNEXTLINE (bugprone-unchecked-optional-access)
			curUpdatesChunck_->Put(k, *v);
		} else {
			curUpdatesChunck_->Remove(k);
		}

		proxy_.Add(k, v);
	}

	template <ModifyOp op>
	Error modifySyncImpl(const StorageOpts& opts, std::string_view k, std::optional<std::string_view> v = std::nullopt)
		RX_REQUIRES(storageMtx_) {
		throwOnStorageCopy();

		Error err;
		if constexpr (op == ModifyOp::Write) {
			// NOLINTNEXTLINE (bugprone-unchecked-optional-access)
			err = storage_->Write(opts, k, *v);
		} else {
			err = storage_->Delete(opts, k);
		}

		if (err.ok()) {
			proxy_.Delete(k);
		}
		return err;
	}

	template <ModifyOp op>
	void modifyAsync(std::string_view k, std::optional<std::string_view> v = std::nullopt) RX_REQUIRES(storageMtx_) {
		if (storage_) {
			if (flushChunkSizeBytes_ && curUpdatesChunck_.updatesCount && !fitsCurrentChunk(k, v)) {
				beginNewUpdatesChunk();
			}
			modifyAsyncImpl<op>(k, v);
			const auto size = curUpdatesChunck_->DataSize();
			asyncBatchesSize_.store(finishedChunksSizeBytes_ + size, std::memory_order_relaxed);
			totalUpdatesCount_.fetch_add(1, std::memory_order_release);
			if (++curUpdatesChunck_.updatesCount == kFlushChunckSize || (flushChunkSizeBytes_ && size >= flushChunkSizeBytes_)) {
				beginNewUpdatesChunk();
			}
		}
	}

	template <ModifyOp op>
	void modifySync(const StorageOpts& opts, std::string_view k, std::optional<std::string_view> v = std::nullopt)
		RX_REQUIRES(storageMtx_) {
		if (!isCopiedNsStorage_ && lastFlushError_.ok()) {
			if (storage_) {
				Error err;
				try {
					err = modifySyncImpl<op>(opts, k, v);
				} catch (Error& e) {
					err = std::move(e);
				}
				if (!err.ok()) {
					scheduleFilesReopen(std::move(err));
					modifyAsync<op>(k, v);
				}
			}
			return;
		}
		modifyAsync<op>(k, v);
	}

	void throwOnStorageCopy() const {
		if (isCopiedNsStorage_) {
			throw Error(errLogic, "Unable to perform this operation with copied storage");
		}
	}

	UpdatesPtrT createUpdatesCollection() noexcept;
	size_t recycledChunksSizeBytes() const noexcept;
	void recycleUpdatesCollection(UpdatesPtrT&& p) noexcept RX_REQUIRES(storageMtx_);
	void scheduleFilesReopen(Error&& e) noexcept {
		setLastFlushError(std::move(e));
		reopenTs_ = ClockT::now_coarse() + kStorageReopenPeriod;
	}
	void reset() noexcept {
		storage_.reset();
		path_.clear();
		lastFlushError_ = Error();
		reopenTs_ = TimepointT();
		updateStatusCache();
	}
	void tryReopenStorage() RX_REQUIRES(flushMtx_, storageMtx_);
	void updateStatusCache() noexcept { statusCache_.Update(Status{bool(storage_.get()), lastFlushError_}, path_); }
	void setLastFlushError(Error&& e) {
		lastFlushError_ = std::move(e);
		updateStatusCache();
	}

	class [[nodiscard]] StatusCache {
	public:
		void Update(Status&& st, std::string path) noexcept {
			lock_guard lck(mtx_);
			status_ = std::move(st);
			path_ = std::move(path);
		}
		void SetEnabled(bool enabled) noexcept {
			lock_guard lck(mtx_);
			status_.isEnabled = enabled;
		}
		Status GetStatus() const noexcept {
			lock_guard lck(mtx_);
			return status_;
		}
		std::string GetPath() const noexcept {
			lock_guard lck(mtx_);
			return path_;
		}

	private:
		mutable mutex mtx_;
		Status status_;
		std::string path_;
	};

	// Kept out of item batches: an old batch must never overwrite already committed system metadata.
	SysRecordUpdates pendingSysRecords_;
	StatusCache statusCache_;  // Status cache to avoid any long locks
	std::deque<UpdatesPtrT> finishedUpdateChuncks_;
	UpdatesPtrT curUpdatesChunck_;
	size_t finishedChunksSizeBytes_ = 0;
	std::atomic<size_t> asyncBatchesSize_ = 0;
	std::atomic<uint32_t> totalUpdatesCount_ = {0};
	// The old and new namespace instances represent the same flush history across a copy commit.
	std::shared_ptr<FlushPerfCounter> flushPerf_ = std::make_shared<FlushPerfCounter>();
	// path_ value and storage_ pointer may be changed under full lock only, so it's valid to read their values under any of flushMtx_ or
	// storageMtx_ locks
	shared_ptr<datastorage::IDataStorage> storage_;
	std::string path_;
	mutable StorageMutex storageMtx_;
	mutable FlushMutex flushMtx_;
	bool isCopiedNsStorage_ = false;
	size_t flushChunkSizeBytes_ = 0;
	// A namespace copy may take the free buffers under FullLock without changing pending writes.
	mutable h_vector<UpdatesPtrT, kMaxRecycledChunks> recycled_;
	std::atomic<int32_t> batchingAdvices_ = {0};
	std::atomic<uint32_t> forceFlushLimit_ = {0};
	Error lastFlushError_;
	TimepointT reopenTs_;

	std::atomic<size_t> batchIdCounter_ = 0;
	struct [[nodiscard]] Proxy {
		Proxy(AsyncStorage& storage) noexcept : storage_(storage) {}

		// Shared batches remain read-only until commit or rollback.
		// FullLock prevents writes to the source, and the copy uses new batch IDs.
		void SnapshotFrom(const Proxy& src) {
			shared_lock lck(src.mtx_);
			map_ = src.map_;
		}

		void Add(std::string_view k, std::optional<std::string_view> v) {
			if (!storage_.withProxy_.load(std::memory_order_relaxed)) {
				return;
			}

			auto key = std::string(k);
			std::optional<std::string> value;
			if (v) {
				value.emplace(*v);
			}

			lock_guard lck(mtx_);
			const auto id = storage_.curUpdatesChunck_->Id();
			auto it = map_.lower_bound(id);
			if (it == map_.end() || it->first != id) {
				it = map_.emplace_hint(it, id, std::make_shared<ProxyBatch>());
			}
			it->second->insert(std::move(key), std::move(value));
		}

		void Delete(std::string_view k) {
			if (!storage_.withProxy_.load(std::memory_order_relaxed)) {
				return;
			}

			auto hash = hash_str{}(k);
			lock_guard lck(mtx_);
			for (const auto& [batchId, batch] : map_) {
				batch->erase(k, hash);
			}
		}

		void Erase(size_t batchId) {
			if (!storage_.withProxy_.load(std::memory_order_relaxed)) {
				return;
			}

			lock_guard lck(mtx_);
			map_.erase(batchId);
		}

		void Clear() noexcept {
			lock_guard lck(mtx_);
			map_ = {};
		}

		std::pair<std::optional<std::string>, Error> Find(std::string_view key) const {
			if (!storage_.withProxy_.load(std::memory_order_relaxed)) {
				return {};
			}

			shared_lock lck(mtx_);
			const auto hash = hash_str{}(key);
			for (auto it = map_.rbegin(); it != map_.rend(); ++it) {
				const auto& batch = *it->second;
				if (auto entry = batch.find(key, hash); entry != batch.end()) {
					const auto& value = entry.value();
					return {value, value ? Error() : Error(errNotFound, "Key not found in async storage")};
				}
			}
			return {};
		}

		size_t AllocatedSize() const noexcept {
			shared_lock lck(mtx_);
			return std::accumulate(map_.begin(), map_.end(), map_.size() * sizeof(decltype(map_)::node_type),
								   [](auto res, const auto& pair) { return res + sizeof(ProxyBatch) + pair.second->allocated_mem_size(); });
		}

	private:
		mutable shared_timed_mutex mtx_;
		using ProxyBatchBase = fast_hash_map<std::string, std::optional<std::string>, hash_str, equal_str, less_str>;
		class [[nodiscard]] ProxyBatch : ProxyBatchBase {
		public:
			using ProxyBatchBase::find;
			using ProxyBatchBase::end;

			void insert(std::string&& key, std::optional<std::string>&& value) {
				if (auto it = ProxyBatchBase::find(key); it != ProxyBatchBase::end()) {
					auto& proxyValue = it->second;
					const auto oldValCapacity = proxyValue ? proxyValue->capacity() : 0;
					proxyValue = std::move(value);
					const auto valCapacity = proxyValue ? proxyValue->capacity() : 0;
					allocated_ += valCapacity - oldValCapacity;
				} else {
					const auto newIt = ProxyBatchBase::try_emplace(std::move(key), std::move(value)).first;
					allocated_ += newIt->first.capacity() + (newIt->second ? newIt->second->capacity() : 0);
				}
			}
			void erase(const std::string_view& key, size_t precalcHash) {
				if (auto it = ProxyBatchBase::find(key, precalcHash); it != ProxyBatchBase::end()) {
					const auto& proxyValue = it->second;
					auto capacityToDecrease = it->first.capacity() + (proxyValue ? proxyValue->capacity() : 0);
					ProxyBatchBase::erase(it);
					allocated_ -= capacityToDecrease;
				}
			}

			size_t allocated_mem_size() const noexcept { return allocated_ + ProxyBatchBase::allocated_mem_size(); }

		private:
			size_t allocated_ = 0;
		};

		std::map<size_t, std::shared_ptr<ProxyBatch>> map_;
		AsyncStorage& storage_;
	} proxy_;
	std::atomic_bool withProxy_ = false;
};

}  // namespace reindexer
