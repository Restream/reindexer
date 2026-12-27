#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "core/namespace/asyncstorage.h"
#include "core/namespace/namespaceimpl.h"
#include "core/storage/leveldbstorage.h"
#include "estl/lock.h"
#include "estl/mutex.h"
#include "gtest/gtest.h"
#include "tools/catch_and_return.h"

namespace reindexer_tests {

using reindexer::Error;

/** @brief Provides test access to namespace storage and its pending and recycled batches. */
class [[nodiscard]] NamespaceStorageTestAccess {
public:
	static std::weak_ptr<reindexer::datastorage::UpdatesCollection> CurrentBatch(const reindexer::AsyncStorage& storage) {
		return storage.curUpdatesChunck_;
	}
	static size_t PoolBytes(const reindexer::AsyncStorage& storage) { return storage.recycledChunksSizeBytes(); }
	static size_t PoolCount(const reindexer::AsyncStorage& storage) { return storage.recycled_.size(); }
	static std::vector<size_t> FinishedSizes(const reindexer::AsyncStorage& storage) {
		std::vector<size_t> sizes;
		sizes.reserve(storage.finishedUpdateChuncks_.size());
		for (const auto& batch : storage.finishedUpdateChuncks_) {
			sizes.push_back(batch->DataSize());
		}
		return sizes;
	}
	static std::vector<uint32_t> FinishedChunkUpdateCounts(const reindexer::NamespaceImpl& ns) {
		const auto& chunks = ns.storage_.finishedUpdateChuncks_;
		std::vector<uint32_t> counts;
		counts.reserve(chunks.size());
		for (const auto& chunk : chunks) {
			counts.push_back(chunk.updatesCount);
		}
		return counts;
	}
	static void AttachStorage(reindexer::NamespaceImpl& ns, std::shared_ptr<reindexer::datastorage::IDataStorage> backend) {
		auto& storage = ns.storage_;
		assertrx(!storage.storage_);
		storage.storage_ = std::move(backend);
		storage.curUpdatesChunck_ = storage.createUpdatesCollection();
		storage.updateStatusCache();
	}
	static void RecoverStorage(reindexer::NamespaceImpl& ns) { ns.storage_.Flush(reindexer::StorageFlushOpts{}.WithImmediateReopen()); }
	static unsigned ReplStateUpdates(const reindexer::NamespaceImpl& ns) { return ns.replStateUpdates_.load(); }
	static bool MigrateToCurrentPK(reindexer::NamespaceImpl& ns);
	static void Update(reindexer::NamespaceImpl& ns, const reindexer::Query& query, const reindexer::RdxContext& rdxCtx);
};

class [[nodiscard]] RecordBatch final : public reindexer::datastorage::UpdatesCollection {
public:
	void Put(std::string_view key, std::string_view value) override {
		serialized_.Put(key, value);
		entries.emplace_back(std::string{key}, std::string{value});
	}
	void Remove(std::string_view key) override {
		serialized_.Remove(key);
		entries.emplace_back(std::string{key}, std::nullopt);
	}
	size_t DataSize() const noexcept override { return serialized_.DataSize(); }
	void Id(uint64_t id) noexcept override { id_ = id; }
	uint64_t Id() const noexcept override { return id_; }
	std::vector<std::pair<std::string, std::optional<std::string>>> entries;

private:
	void clear() override {
		serialized_.Clear();
		entries.clear();
	}
	reindexer::datastorage::LevelDbBatchBuffer serialized_;
	uint64_t id_ = 0;
};

/** @brief Models atomic batches and loss of writes that were not covered by a successful Sync. */
class [[nodiscard]] RecordStorage final : public reindexer::datastorage::IDataStorage {
public:
	enum class [[nodiscard]] Failure { None, BeforeWrite, AfterWrite };

	Error Open(const std::string&, const StorageOpts&) noexcept override { return Error(); }
	Error Read(const StorageOpts&, std::string_view key, std::string& value) noexcept override {
		try {
			reindexer::lock_guard lock{mutex_};
			if (key == readErrorKey_) {
				return Error(errLogic, "Injected read error");
			}
			if (const auto it = data_.find(key); it != data_.end()) {
				value = it->second;
				return Error();
			}
			return Error(errNotFound, "Missing test key");
		} CATCH_AND_RETURN
	}
	Error Write(const StorageOpts& opts, std::string_view key, std::string_view value) noexcept override {
		try {
			RecordBatch batch;
			batch.Put(key, value);
			return Write(opts, batch);
		} CATCH_AND_RETURN
	}
	Error Write(const StorageOpts& opts, reindexer::datastorage::UpdatesCollection& updates) noexcept override {
		try {
			std::function<void()> beforeWrite;
			{
				reindexer::lock_guard lock{mutex_};
				beforeWrite = std::exchange(beforeWrite_, {});
			}
			if (beforeWrite) {
				beforeWrite();
			}
			reindexer::lock_guard lock{mutex_};
			++attempts_;
			const auto failure = std::exchange(failure_, Failure::None);
			if (failure == Failure::BeforeWrite) {
				return Error(errLogic, "Injected error before atomic write");
			}
			const auto& entries = dynamic_cast<RecordBatch&>(updates).entries;
			if (!writeErrorPrefix_.empty() && std::any_of(entries.begin(), entries.end(), [this](const auto& entry) RX_REQUIRES(mutex_) {
					return entry.first.starts_with(writeErrorPrefix_);
				})) {
				return Error(errLogic, "Injected key write error");
			}
			auto next = data_;
			for (const auto& [key, value] : entries) {
				if (value) {
					next.insert_or_assign(key, *value);
				} else {
					next.erase(key);
				}
			}
			data_.swap(next);
			if (opts.IsSync()) {
				durable_ = data_;
			}
			if (failure == Failure::AfterWrite) {
				return Error(errLogic, "Injected error after atomic write");
			}
			return Error();
		} CATCH_AND_RETURN
	}
	Error Delete(const StorageOpts& opts, std::string_view key) noexcept override {
		try {
			RecordBatch batch;
			batch.Remove(key);
			return Write(opts, batch);
		} CATCH_AND_RETURN
	}
	reindexer::datastorage::Snapshot::Ptr MakeSnapshot() override { return {}; }
	void ReleaseSnapshot(reindexer::datastorage::Snapshot::Ptr) override {}
	Error Flush() noexcept override { return Error(); }
	Error Reopen() noexcept override {
		reindexer::lock_guard lock{mutex_};
		++reopenAttempts_;
		return Error();
	}
	reindexer::datastorage::Cursor* GetCursor(StorageOpts&) override { return nullptr; }
	reindexer::datastorage::UpdatesCollection* GetUpdatesCollection() override { return new RecordBatch; }
	void Destroy(const std::string&) override {}
	Error Repair(const std::string&) noexcept override { return Error(); }
	reindexer::datastorage::StorageType Type() const noexcept override { return reindexer::datastorage::StorageType::LevelDB; }

	void ExpectBody(std::string_view key, std::string_view body) {
		std::string value;
		const auto err = Read(StorageOpts{}, key, value);
		ASSERT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(value, body);
	}

	void FailNextWrite(Failure failure) {
		reindexer::lock_guard lock{mutex_};
		failure_ = failure;
	}
	void FailRead(std::string key) {
		reindexer::lock_guard lock{mutex_};
		readErrorKey_ = std::move(key);
	}
	void FailWritesWithPrefix(std::string prefix) {
		reindexer::lock_guard lock{mutex_};
		writeErrorPrefix_ = std::move(prefix);
	}
	void BeforeNextWrite(std::function<void()> fn) {
		reindexer::lock_guard lock{mutex_};
		beforeWrite_ = std::move(fn);
	}
	void LoseUnsyncedWrites() {
		reindexer::lock_guard lock{mutex_};
		data_ = durable_;
	}
	size_t CountKeys(std::string_view prefix) const {
		reindexer::lock_guard lock{mutex_};
		return std::count_if(data_.begin(), data_.end(), [prefix](const auto& entry) { return entry.first.starts_with(prefix); });
	}
	size_t Attempts() const {
		reindexer::lock_guard lock{mutex_};
		return attempts_;
	}
	size_t ReopenAttempts() const {
		reindexer::lock_guard lock{mutex_};
		return reopenAttempts_;
	}

private:
	mutable reindexer::mutex mutex_;
	std::map<std::string, std::string, std::less<>> data_ RX_GUARDED_BY(mutex_);
	decltype(data_) durable_ RX_GUARDED_BY(mutex_);
	Failure failure_ RX_GUARDED_BY(mutex_) = Failure::None;
	std::string readErrorKey_ RX_GUARDED_BY(mutex_);
	std::string writeErrorPrefix_ RX_GUARDED_BY(mutex_);
	std::function<void()> beforeWrite_ RX_GUARDED_BY(mutex_);
	size_t attempts_ RX_GUARDED_BY(mutex_) = 0;
	size_t reopenAttempts_ RX_GUARDED_BY(mutex_) = 0;
};

}  // namespace reindexer_tests
