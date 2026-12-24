#include <iostream>
#include <limits>
#include <thread>
#include "core/namespace/asyncstorage.h"
#include "core/storage/storage_prefixes.h"
#include "core/system_ns_names.h"
#include "namespace_dataset_test_base.h"
#include "tools/fsops.h"
#include "tools/scope_guard.h"
#include "wal/waltracker.h"

namespace reindexer_tests {

using reindexer::IndexOpts;
using reindexer::Variant;

class [[nodiscard]] NamespaceLifecycle : public NamespaceDatasetTestBase {
protected:
	void checkTruncate(const std::function<Error(const std::string&)>& truncate);

private:
	void insertTruncateItem(int i);

	const std::string truncateNamespace_ = "truncate_namespace";
};

void NamespaceLifecycle::insertTruncateItem(int i) {
	Item item = NewItem(truncateNamespace_);
	item[idIdxName_] = i;
	item["data"] = rand();
	item["price"] = rand();
	item["serialNumber"] = i * 100;
	item["fileName"] = "File" + std::to_string(i);
	item["ft11"] = RandString();
	item["ft12"] = RandString();
	item["ft21"] = RandString();
	item["ft22"] = RandString();
	item["ft23"] = RandString();
	rt.Insert(truncateNamespace_, item);
}

void NamespaceLifecycle::checkTruncate(const std::function<Error(const std::string&)>& truncate) {
	using reindexer::IndexOpts;

	rt.OpenNamespace(truncateNamespace_);
	DefineNamespaceDataset(
		truncateNamespace_,
		{IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"date", "", "int64", IndexOpts(), 0},
		 IndexDeclaration{"price", "", "int64", IndexOpts(), 0}, IndexDeclaration{"serialNumber", "", "int64", IndexOpts(), 0},
		 IndexDeclaration{"fileName", "", "string", IndexOpts(), 0}});
	DefineNamespaceDataset(truncateNamespace_, {IndexDeclaration{"ft11", "text", "string", IndexOpts(), 0},
												IndexDeclaration{"ft12", "text", "string", IndexOpts(), 0},
												IndexDeclaration{"ft11+ft12=ft13", "text", "composite", IndexOpts(), 0}});
	DefineNamespaceDataset(truncateNamespace_, {IndexDeclaration{"ft21", "text", "string", IndexOpts(), 0},
												IndexDeclaration{"ft22", "text", "string", IndexOpts(), 0},
												IndexDeclaration{"ft23", "text", "string", IndexOpts(), 0},
												IndexDeclaration{"ft21+ft22+ft23=ft24", "text", "composite", IndexOpts(), 0}});

	static constexpr int itemsCount = 1000;
	for (int i = 0; i < itemsCount; ++i) {
		insertTruncateItem(i);
	}

	const static Query q{truncateNamespace_};
	QueryResults qr1 = rt.Select(q);
	ASSERT_EQ(itemsCount, qr1.Count());

	auto err = truncate(truncateNamespace_);
	ASSERT_TRUE(err.ok()) << err.what();

	QueryResults qr2 = rt.Select(q);
	ASSERT_EQ(0, qr2.Count());

	insertTruncateItem(1);

	QueryResults qr3 = rt.Select(q);
	ASSERT_EQ(1, qr3.Count());
}

TEST_F(NamespaceLifecycle, TruncateNamespace) {
	checkTruncate([&](const std::string& nsName) { return rt.reindexer->TruncateNamespace(nsName); });
	checkTruncate([&](const std::string& nsName) {
		QueryResults qr;
		return rt.reindexer->ExecSQL("TRUNCATE " + nsName, qr);
	});
}

TEST_F(NamespaceLifecycle, DeleteLastItems) {
	// Check for bug with memory access after items removing
	defineDefaultNamespace();
	fillDefaultNamespace(2);
	auto cnt = rt.Delete(Query(default_namespace));
	ASSERT_EQ(cnt, 2);
}

TEST_F(NamespaceLifecycle, IncorrectNsName) {
	auto check = [&](const std::vector<std::string_view>& names, auto func) {
		for (const auto& v : names) {
			func(v);
		}
	};
	std::vector<std::string_view> variants = {"tes@t1", "@test1", "test1@",	 "tes#t1",	  "#test1",		  "test1#", "test 1",
											  " test1", "test1 ", "'test1'", "\"test1\"", "<a>test1</a>", "/test1", "test1,test2"};

	auto open = [&](std::string_view name) {
		auto err = rt.reindexer->OpenNamespace(name);
		ASSERT_FALSE(err.ok());
		ASSERT_EQ(err.whatStr(),
				  fmt::format("Namespace name '{}' contains invalid character. Only alphas, digits,'_','-', are allowed", name));
	};
	check(variants, open);

	variants.emplace_back(reindexer::kConfigNamespace);
	auto add = [&](std::string_view name) {
		reindexer::NamespaceDef nsDef(name);
		auto err = rt.reindexer->AddNamespace(nsDef);
		ASSERT_FALSE(err.ok());
		ASSERT_EQ(err.whatStr(),
				  fmt::format("Namespace name '{}' contains invalid character. Only alphas, digits,'_','-', are allowed", name));
	};
	check(variants, add);

	auto rename = [&](std::string_view name) {
		const std::string_view kNsName("test3");
		reindexer::NamespaceDef nsDef(kNsName);
		rt.AddNamespace(nsDef);
		auto err = rt.reindexer->RenameNamespace(kNsName, std::string(name));
		ASSERT_FALSE(err.ok());
		ASSERT_EQ(err.whatStr(),
				  fmt::format("Namespace name '{}' contains invalid character. Only alphas, digits,'_','-', are allowed", name));
		rt.DropNamespace(kNsName);
	};
	check(variants, rename);
}

class [[nodiscard]] NamespaceProfiling : public ReindexerApi {};

TEST_F(NamespaceProfiling, QueryperfstatsNsDummyTest) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});

	Item item = NewItem(reindexer::kConfigNamespace);
	ASSERT_TRUE(item.Status().ok()) << item.Status().what();

	constexpr std::string_view newConfig = R"json({
                        "type":"profiling",
                        "profiling":{
                            "queriesperfstats":true,
                            "queries_threshold_us":0,
                            "perfstats":true,
                            "memstats":true,
                            "long_queries_logging":{
                                "select":{
                                    "threshold_us": 1000000,
                                    "normalized": false
                                },
                                "update_delete":{
                                    "threshold_us": 1000000,
                                    "normalized": false
                                },
                                "transaction":{
                                    "threshold_us": 1000000,
                                    "avg_step_threshold_us": 1000
                                }
                            }
                        }
                    })json";
	rt.UpsertJSON(reindexer::kConfigNamespace, newConfig);

	struct [[nodiscard]] QueryPerformance {
		std::string query;
		double latencyStddev = 0;
		int64_t minLatencyUs = 0;
		int64_t maxLatencyUs = 0;
		void Dump() const {
			std::cout << "stddev: " << latencyStddev << std::endl;
			std::cout << "min: " << minLatencyUs << std::endl;
			std::cout << "max: " << maxLatencyUs << std::endl;
		}
	};

	const auto testQuery = Query(default_namespace).Limit(0).ReqTotal();
	const std::string querySql(testQuery.GetSQL(true));

	auto performSimpleQuery = [&]() { auto qr = rt.Select(testQuery); };

	auto getPerformanceParams = [&](QueryPerformance& performanceRes) {
		auto qres = rt.Select(Query(reindexer::kQueriesPerfStatsNamespace).Where("query", CondEq, Variant(querySql)));
		if (qres.Count() == 0) {
			auto qr = rt.Select(Query(reindexer::kQueriesPerfStatsNamespace));
			ASSERT_GT(qr.Count(), 0) << "#queriesperfstats table is empty!";
			for (auto& it : qr) {
				std::cout << it.GetItem(false).GetJSON() << std::endl;
			}
		}
		ASSERT_EQ(qres.Count(), 1);
		Item item = qres.begin().GetItem(false);
		performanceRes.latencyStddev = item["latency_stddev"].As<double>();
		performanceRes.minLatencyUs = item["min_latency_us"].As<int64_t>();
		performanceRes.maxLatencyUs = item["max_latency_us"].As<int64_t>();
		performanceRes.query = item["query"].As<std::string>();
	};

	sleep(1);

	QueryPerformance prevQperf;
	for (size_t i = 0; i < 1000; ++i) {
		performSimpleQuery();
		QueryPerformance qperf;
		getPerformanceParams(qperf);
		if ((qperf.minLatencyUs > qperf.maxLatencyUs) || (qperf.latencyStddev < 0) || (qperf.latencyStddev > qperf.maxLatencyUs)) {
			qperf.Dump();
		}
		ASSERT_TRUE(qperf.minLatencyUs <= qperf.maxLatencyUs);
		ASSERT_TRUE((qperf.latencyStddev >= 0) && (qperf.latencyStddev <= qperf.maxLatencyUs));
		if (i > 0) {
			ASSERT_TRUE(qperf.minLatencyUs <= prevQperf.minLatencyUs);
			ASSERT_TRUE(qperf.maxLatencyUs >= prevQperf.maxLatencyUs);
		}
		ASSERT_TRUE(qperf.query == "SELECT COUNT(*) FROM test_namespace") << qperf.query;
		prevQperf = qperf;
	}
}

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

		StorageOpts opts;
		auto cursor = copy.GetCursor(opts);
		cursor->Seek("changed");
		ASSERT_TRUE(cursor->Valid());
		EXPECT_EQ(cursor->Key(), "changed");
		EXPECT_EQ(cursor->Value(), "source");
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
	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "AsyncStorage.SyncReadConcurrentTest/");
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

TEST(WALTracker, ResetDropsQueuedWalKeysBeforeClose) {
	using namespace reindexer;

	AsyncStorage storage;
	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "WALTracker.ResetDropsQueuedWalKeysBeforeClose/");
	std::ignore = fs::RmDirAll(kStoragePath);
	auto err = storage.Open(datastorage::StorageType::LevelDB, {}, kStoragePath, StorageOpts{}.CreateIfMissing());
	ASSERT_TRUE(err.ok()) << err.what();
	auto storageGuard = MakeScopeGuard([&storage, &kStoragePath] {
		storage.Close();
		std::ignore = fs::RmDirAll(kStoragePath);
	});

	auto countWalKeys = [&storage]() {
		StorageOpts opts;
		opts.FillCache(false);
		auto dbIter = storage.GetCursor(opts);
		size_t n = 0;
		for (dbIter->Seek(kStorageWALPrefix);
			 dbIter->Valid() && dbIter->GetComparator().Compare(dbIter->Key(), std::string_view(kStorageWALPrefix "\xFF\xFF\xFF\xFF")) < 0;
			 dbIter->Next()) {
			++n;
		}
		return n;
	};

	constexpr int64_t kWalSize = 1000;
	WALTracker wal(kWalSize);
	wal.Init(kWalSize, std::numeric_limits<int64_t>::max(), -1, storage);

	for (int i = 0; i < 3; ++i) {
		std::ignore = wal.Add(WALRecord(WalPutMeta, "flushed", std::to_string(i), false), lsn_t());
	}
	storage.Flush(StorageFlushOpts{});
	ASSERT_EQ(countWalKeys(), 3);

	for (int i = 0; i < 3; ++i) {
		std::ignore = wal.Add(WALRecord(WalPutMeta, "dest-only", "stale", false), lsn_t());
	}
	ASSERT_EQ(countWalKeys(), 3) << "queued WAL writes must not be flushed into the storage before Reset";
	ASSERT_EQ(wal.size(), 6);

	wal.Reset();
	ASSERT_EQ(wal.size(), 0);
	ASSERT_EQ(countWalKeys(), 0);

	// CloseStorage Flush would persist leftover async deletes/writes. Keys must already be gone.
	storage.Flush(StorageFlushOpts{});
	ASSERT_EQ(countWalKeys(), 0);
}

}  // namespace reindexer_tests
