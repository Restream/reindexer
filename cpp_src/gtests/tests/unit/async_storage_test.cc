#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>
#include "async_storage_test_helpers.h"
#include "core/namespace/asyncstorage.h"
#include "core/storage/storagefactory.h"
#include "gtest/gtest.h"
#include "tools/fsops.h"
#include "tools/scope_guard.h"
#include "vendor/fmt/format.h"

namespace reindexer_tests {
namespace {

void checkStoredValue(const reindexer::AsyncStorage& storage, std::string_view key, std::string_view expected) {
	StorageOpts opts;
	auto cursor = storage.GetCursor(opts);
	cursor->Seek(key);
	ASSERT_TRUE(cursor->Valid());
	ASSERT_EQ(cursor->Key(), key);
	EXPECT_EQ(cursor->Value(), expected);
}

}  // namespace

TEST(AsyncStorage, SyncReadSimpleTest) {
	using namespace reindexer;
	constexpr static int kTestBatchSize = AsyncStorage::kFlushChunckSize + 100;

	AsyncStorage storage;
	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.SyncReadSimpleTest/");
	std::ignore = fs::RmDirAll(kStoragePath);
	auto err = storage.Open(datastorage::StorageType::LevelDB, {}, kStoragePath, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();

	auto test = [&storage]() {
		enum [[nodiscard]] State { BeforeFlush, AfterFlush, AfterRemove };
		auto read = [&](State state) {
			for (int i = 0; i < kTestBatchSize; ++i) {
				const bool mustBeFound = state == AfterFlush || (storage.WithProxy() && state == BeforeFlush);
				auto expected = mustBeFound ? std::to_string(i) : std::string{};

				std::string value;
				auto err = storage.Read(StorageOpts{}, std::to_string(i), value);
				ASSERT_EQ(err.code(), mustBeFound ? errOK : errNotFound) << err.what();
				ASSERT_EQ(value, expected);
			}
		};

		for (int i = 0; i < kTestBatchSize; ++i) {
			storage.Write(std::to_string(i), std::to_string(i));
		}

		read(BeforeFlush);
		storage.Flush(StorageFlushOpts{});
		read(AfterFlush);

		for (int i = 0; i < kTestBatchSize; ++i) {
			if (storage.WithProxy()) {
				storage.Remove(std::to_string(i));
			} else {
				storage.RemoveSync(StorageOpts{}, std::to_string(i));
			}
		}
		read(AfterRemove);
	};

	test();
	storage.WithProxy(true);
	test();
}

TEST(AsyncStorage, ProxyMemStatOnValueReplacement) {
	const auto kStoragePath = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "AsyncStorage.ProxyMemStatOnValueReplacement/");
	std::ignore = reindexer::fs::RmDirAll(kStoragePath);
	const auto cleanup = reindexer::MakeScopeGuard([&kStoragePath] { std::ignore = reindexer::fs::RmDirAll(kStoragePath); });
	reindexer::AsyncStorage storage;
	auto err = storage.Open(reindexer::datastorage::StorageType::LevelDB, {}, kStoragePath, ::StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();
	storage.WithProxy(true);

	// Warm up the batch so comparisons do not depend on its initial hash-table allocation.
	storage.Remove("key");
	const auto removedValueSize = storage.GetProxyMemStat();
	storage.RemoveSync(::StorageOpts{}, "key");
	const auto erasedKeySize = storage.GetProxyMemStat();
	const std::string largeValue(64 * 1024, 'x');
	for (const bool sync : {false, true}) {
		for (const auto& value : {std::string(1024, 'y'), std::string{"short"}, std::string{}}) {
			SCOPED_TRACE(testing::Message() << "sync=" << sync << ", value size=" << value.size());
			storage.Write("key", largeValue);
			storage.Write("key", value);
			std::string actualValue;
			err = storage.Read(::StorageOpts{}, "key", actualValue);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(value, actualValue);

			if (sync) {
				storage.RemoveSync(::StorageOpts{}, "key");
			} else {
				storage.Remove("key");
			}
			ASSERT_EQ(sync ? erasedKeySize : removedValueSize, storage.GetProxyMemStat());
		}
	}
	storage.Write("key", largeValue);
	storage.Write("key", "short");
	storage.Flush(reindexer::StorageFlushOpts{});
	EXPECT_EQ(0, storage.GetProxyMemStat());
	std::string actualValue;
	err = storage.Read(::StorageOpts{}, "key", actualValue);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ("short", actualValue);
}

TEST(AsyncStorage, RecyclingDestroysOversizedRealLevelDbBatch) {
	using namespace reindexer;
	using StorageAccess = NamespaceStorageTestAccess;
	constexpr size_t kMaxRecycledChunkSize = 8 * 1024 * 1024;
	const auto path = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.RecyclingDestroysOversizedRealLevelDbBatch");
	std::ignore = fs::RmDirAll(path);
	auto cleanup = MakeScopeGuard([&path] { std::ignore = fs::RmDirAll(path); });
	AsyncStorage storage;
	const auto err = storage.Open(datastorage::StorageType::LevelDB, {}, path, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();

	storage.Write("small", "value");
	const auto smallBatch = StorageAccess::CurrentBatch(storage);
	storage.Flush(StorageFlushOpts{});
	ASSERT_FALSE(smallBatch.expired());
	ASSERT_EQ(StorageAccess::PoolCount(storage), 1);

	const auto oversizedBatch = StorageAccess::CurrentBatch(storage);
	const std::string value(kMaxRecycledChunkSize, 'x');
	storage.Write("large", value);
	ASSERT_FALSE(oversizedBatch.expired());
	ASSERT_GT(oversizedBatch.lock()->DataSize(), kMaxRecycledChunkSize);
	storage.Flush(StorageFlushOpts{});

	EXPECT_TRUE(oversizedBatch.expired());
	EXPECT_EQ(StorageAccess::PoolCount(storage), 0);
	ASSERT_FALSE(smallBatch.expired());
	EXPECT_EQ(StorageAccess::CurrentBatch(storage).lock(), smallBatch.lock());
	checkStoredValue(storage, "large", value);
	storage.Close();
}

TEST(AsyncStorage, CopyPreservesPendingWritesAndRemovals) {
	using namespace reindexer;
	const auto path = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.CopyPreservesPendingWritesAndRemovals");
	std::ignore = fs::RmDirAll(path);
	auto cleanup = MakeScopeGuard([&path] { std::ignore = fs::RmDirAll(path); });
	AsyncStorage source;
	const auto err = source.Open(datastorage::StorageType::LevelDB, {}, path, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();
	source.WithProxy(true);
	source.WriteSync({}, "removed", "disk");
	source.Remove("removed");
	source.Write("added", "pending");
	source.Write("changed", "source");

	auto lock = source.LockForCopy();
	AsyncStorage copy{source, lock};
	const auto check = [&copy](std::string_view expected) {
		std::string value;
		EXPECT_EQ(copy.Read({}, "removed", value).code(), errNotFound);
		ASSERT_TRUE(copy.Read({}, "added", value).ok());
		EXPECT_EQ(value, "pending");
		ASSERT_TRUE(copy.Read({}, "changed", value).ok());
		EXPECT_EQ(value, expected);
	};
	check("source");
	copy.Write("changed", "copy");
	check("copy");
	copy.InheritUpdatesFrom(source, lock);
	lock.unlock();
	EXPECT_EQ(source.GetProxyMemStat(), 0);
	check("copy");
	{
		auto batching = copy.AdviceBatching();
		copy.Flush({});
		check("copy");
		checkStoredValue(copy, "changed", "source");
	}
	copy.Flush({});
	EXPECT_EQ(copy.GetProxyMemStat(), 0);
	check("copy");
}

TEST(AsyncStorage, SyncReadConcurrentTest) {
	using namespace reindexer;
	constexpr static int kTestBatchSize = AsyncStorage::kFlushChunckSize + 100;
#ifndef REINDEX_WITH_TSAN
	const size_t limit = 1'000'000;
#else
	const size_t limit = 100'000;
#endif
	AsyncStorage storage;
	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.SyncReadConcurrentTest/");
	std::ignore = fs::RmDirAll(kStoragePath);
	auto err = storage.Open(datastorage::StorageType::LevelDB, {}, kStoragePath, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();

	storage.WithProxy(true);

	std::atomic_bool stopped = false;
	auto flushThread = std::thread([&storage, &stopped] {
		while (!stopped) {
			storage.Flush(StorageFlushOpts{});
			std::this_thread::sleep_for(std::chrono::milliseconds(200 + std::rand() % 100));
		}

		storage.Flush(StorageFlushOpts{});
	});

	std::atomic<size_t> inserted = 0;

	auto writeReadThread = std::thread([&inserted, &stopped, &storage] {
		while (inserted.load(std::memory_order_acquire) < limit) {
			auto from = inserted.load(std::memory_order_acquire);
			auto to = from + kTestBatchSize;
			for (size_t i = from; i < to; ++i) {
				storage.Write(std::to_string(i), std::to_string(i));
				inserted.fetch_add(1, std::memory_order_release);
			}

			Error err;
			std::string value;
			for (size_t i = from; i < to; ++i) {
				err = storage.Read(StorageOpts{}, std::to_string(i), value);
				ASSERT_TRUE(err.ok()) << err.what();
				ASSERT_EQ(value, std::to_string(i));
			}

			std::this_thread::sleep_for(std::chrono::milliseconds(50 + std::rand() % 50));
		}
		stopped = true;
	});

	auto readThread = std::thread([&inserted, &stopped, &storage] {
		while (!stopped) {
			auto lim = inserted.load(std::memory_order_acquire);
			auto from = lim ? std::rand() % lim : 0;
			auto to = std::min(from + 10 * kTestBatchSize, lim);
			std::string value;
			for (size_t i = from; i < to; ++i) {
				auto err = storage.Read(StorageOpts{}, std::to_string(i), value);
				ASSERT_TRUE(err.ok()) << err.what();
				ASSERT_EQ(value, std::to_string(i));
			}
			// TODO: Delete this sleep when switching to RocksDB.
			// Right now, a read timeout is needed in order to avoid read-write degradation inside leveldb lib(#2193).
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		}
	});

	writeReadThread.join();
	readThread.join();
	flushThread.join();

	std::string value;
	for (size_t i = 0; i < inserted; ++i) {
		err = storage.Read(StorageOpts{}, std::to_string(i), value);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_EQ(std::to_string(i), value);
	}

	for (size_t i = 0; i < inserted; ++i) {
		storage.RemoveSync(StorageOpts{}, std::to_string(i));
	}

	for (size_t i = 0; i < inserted; ++i) {
		err = storage.Read(StorageOpts{}, std::to_string(i), value);
		ASSERT_EQ(err.code(), errNotFound) << err.what();
	}
}

TEST(AsyncStorage, ConsistReadWriteRemoveTest) {
	using namespace reindexer;
	constexpr static int kTestBatchSize = AsyncStorage::kFlushChunckSize + 100;
	enum class [[nodiscard]] State { NotInit = -2, Unset = -1 };

	AsyncStorage storage;
	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.ConsistReadWriteRemoveTest/");
	std::ignore = fs::RmDirAll(kStoragePath);
	auto err = storage.Open(datastorage::StorageType::LevelDB, {}, kStoragePath, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();

	storage.WithProxy(true);

	const size_t limit = 100'000;
	std::vector<std::atomic<int>> checkKeyValues(limit);
	for (size_t i = 0; i < limit; ++i) {
		checkKeyValues[i] = int(State::NotInit);
	}

	std::atomic_bool stopped = false;
	auto flushThread = std::thread([&storage, &stopped] {
		while (!stopped) {
			storage.Flush(StorageFlushOpts{});
			std::this_thread::sleep_for(std::chrono::milliseconds(200 + std::rand() % 100));
		}

		storage.Flush(StorageFlushOpts{});
	});

	auto write = [&](int idx) {
		auto value = std::rand() % 1000;
		storage.Write(std::to_string(idx), std::to_string(value));
		checkKeyValues[idx].store(value, std::memory_order_release);
	};

	auto remove = [&](int idx) {
		storage.Remove(std::to_string(idx));
		checkKeyValues[idx].store(int(State::Unset), std::memory_order_release);
	};

	auto read = [&](int idx) {
		std::string value;
		auto expected = checkKeyValues[idx].load(std::memory_order_acquire);
		auto err = storage.Read(StorageOpts{}, std::to_string(idx), value);

		if (State(expected) == State::NotInit || State(expected) == State::Unset) {
			ASSERT_EQ(err.code(), errNotFound) << fmt::format("i = {}, expected={}, value = {} err = {}", idx, expected, value, err.what());
		} else {
			ASSERT_EQ(value, std::to_string(expected));
		}
	};

	using testScenario = std::vector<std::function<void(int)>>;
	std::vector<testScenario> scenarioChains{
		testScenario{write, read},		 testScenario{write, read, remove, read}, testScenario{remove, read, write, read},
		testScenario{read, write, read}, testScenario{read, remove, read},		  testScenario{read},
	};

	auto mainThread = std::thread([&] {
		while (!stopped) {
			const auto from = std::rand() % (limit - kTestBatchSize - 1);
			for (size_t i = from; i < from + kTestBatchSize; ++i) {
				auto scenario = scenarioChains[std::rand() % scenarioChains.size()];
				for (auto& op : scenario) {
					op(i);
				}
			}
		}
	});

	auto checkFillingThread = std::thread([&]() {
		while (!stopped) {
			auto filledCount = std::count_if(checkKeyValues.begin(), checkKeyValues.end(), [](const auto& value) {
				return value.load(std::memory_order_acquire) != int(State::NotInit);
			});
			if (float(filledCount) / float(limit) > 0.9) {
				stopped = true;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(500));
		}
	});

	flushThread.join();
	mainThread.join();
	checkFillingThread.join();

	for (size_t i = 0; i < limit; ++i) {
		read(i);
	}
}

TEST(AsyncStorage, CopiedChunksKeepPendingValuesVisibleAcrossPartialFlush) {
	using namespace reindexer;
	for (auto type : datastorage::StorageFactory::getAvailableTypes()) {
		SCOPED_TRACE(datastorage::StorageTypeToString(type));
		const auto path = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.CopiedChunks." + datastorage::StorageTypeToString(type));
		std::ignore = fs::RmDirAll(path);
		auto cleanup = MakeScopeGuard([&path] { std::ignore = fs::RmDirAll(path); });
		AsyncStorage storage;
		const auto err = storage.Open(type, "items", path, StorageOpts{}.CreateIfMissing());
		ASSERT_TRUE(err.ok()) << err.what();
		// Each Put fits on its own, but "batch" and "new" must end up in separate chunks on both backends.
		storage.SetFlushChunkSizeBytes(32);
		storage.WithProxy(true);
		storage.Write("k", "initial");
		storage.Flush(StorageFlushOpts{});
		storage.Write("k", "source");
		auto lock = storage.LockForCopy();
		AsyncStorage copy{storage, lock};
		copy.Write("k", "batch");
		copy.Write("k", "new");
		copy.InheritUpdatesFrom(storage, lock);
		lock.unlock();
		checkStoredValue(copy, "k", "initial");
		std::string value;
		{
			auto batching = copy.AdviceBatching();
			copy.Flush(StorageFlushOpts{});
			checkStoredValue(copy, "k", "batch");
			// The active chunk still supplies the newest value through the proxy.
			ASSERT_TRUE(copy.Read(StorageOpts{}, "k", value).ok());
			EXPECT_EQ(value, "new");
		}
		copy.Flush(StorageFlushOpts{});
		EXPECT_EQ(copy.GetProxyMemStat(), 0);
		copy.Close();
		ASSERT_TRUE(copy.Open(type, "items", path, StorageOpts{}).ok());
		ASSERT_TRUE(copy.Read(StorageOpts{}, "k", value).ok());
		EXPECT_EQ(value, "new");
		copy.Close();
	}
}

}  // namespace reindexer_tests
