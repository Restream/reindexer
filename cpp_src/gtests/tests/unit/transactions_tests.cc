#include <latch>
#include <thread>
#include "core/id_type.h"
#include "core/system_ns_names.h"
#include "tools/fsops.h"
#include "transaction_api.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

#if defined(__GNUC__) && !defined(__clang__) && defined(REINDEX_WITH_TSAN)
// GCC-only workaround for a known false-positive -Warray-bounds warning
// triggered by std::thread when building with ThreadSanitizer.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Warray-bounds"
#endif

using reindexer::IndexOpts;
using reindexer::FloatVectorIndexOpts;
using reindexer::MultithreadingMode;

TEST_F(TransactionApi, ConcurrencyTest) {
	using reindexer::fs::GetTempDir;
	using reindexer::fs::JoinPath;

	const std::string kDir = JoinPath(GetTempDir(), "TransactionApi/ConcurrencyTest");
	const std::string kDsn = "builtin://" + kDir;
	rt.reindexer.reset();
	std::ignore = reindexer::fs::RmDirAll(kDir);

	std::unique_ptr<Reindexer> rx = std::make_unique<Reindexer>();
	Error err = rx->Connect(kDsn);
	ASSERT_TRUE(err.ok()) << err.what();

	rt.EnablePerfStats(*rx);

	OpenNamespace(*rx);
	SetTxCopyConfigs(*rx);

	const std::array<DataRange, 5> ranges = {{{0, 1000, "initial"},
											  {1000, 49000, "first_writer"},
											  {49000, 55000, "second_writer"},
											  {55000, 130000, "third_writer"},
											  {130000, 190000, "fourth_writer"}}};

#if !RX_WITH_SLOW_RUNTIME
	const size_t smallPortion = 100;
	const size_t mediumPortion = 1000;
	const size_t bigPortion = 15000;
	const size_t hugePortion = 30000;
	const auto selectLimit = reindexer::IdType::Max().ToNumber();
#else	// RX_WITH_SLOW_RUNTIME
	const size_t smallPortion = 100;
	const size_t mediumPortion = 1000;
	const size_t bigPortion = 3000;
	const size_t hugePortion = 10000;
	const int selectLimit = 6000;
#endif	// RX_WITH_SLOW_RUNTIME

	constexpr int kWriterCount = 4;
	constexpr int kReaderCount = 2;
	std::latch startWriting(kWriterCount + kReaderCount);
	std::atomic<unsigned> totalTxs{0}, expectedTotalItems{unsigned(ranges[0].till - ranges[0].from)};

	AddDataToNsTx(*rx, ranges[0].from, ranges[0].till, ranges[0].data);
	++totalTxs;
	std::vector<std::thread> readThreads;
	std::vector<std::thread> writeThreads;
	std::atomic<bool> stop{false};

	auto selectFn = [&] {
		bool firstRead = true;
		while (!stop.load()) {
			SelectData(*rx, GetItemsCount(*rx), selectLimit);
			if (firstRead) {
				startWriting.count_down();
				firstRead = false;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(50));
		}
	};

	readThreads.reserve(kReaderCount);
	for (int i = 0; i < kReaderCount; ++i) {
		readThreads.emplace_back(selectFn);
	}

	writeThreads.emplace_back(
		[&](int id) {
			size_t from = ranges[id].from;
			startWriting.arrive_and_wait();
			for (size_t i = 0; i < 3; ++i) {
				size_t portion = GetPortion(from, bigPortion, ranges[id].till);
				AddDataToNsTx(*rx, from, bigPortion, ranges[id].data);
				expectedTotalItems += portion;
				++totalTxs;
				from += portion;
				std::this_thread::yield();
				portion = GetPortion(from, mediumPortion, ranges[id].till);
				AddDataToNsTx(*rx, from, mediumPortion, ranges[id].data);
				expectedTotalItems += portion;
				++totalTxs;
				from += portion;
				std::this_thread::yield();
			}
		},
		1);
	writeThreads.emplace_back(
		[&](int id) {
			size_t from = ranges[id].from;
			size_t till = ranges[id].till;
			size_t portion = 0;
			startWriting.arrive_and_wait();
			for (size_t pos = from; pos < till; pos += portion) {
				portion = GetPortion(from, smallPortion, till);
				AddDataToNsTx(*rx, pos, portion, ranges[id].data);
				expectedTotalItems += portion;
				++totalTxs;
				std::this_thread::yield();
			}
		},
		2);
	writeThreads.emplace_back(
		[&](int id) {
			size_t from = ranges[id].from;
			startWriting.arrive_and_wait();
			for (size_t i = 0; i < 5; ++i) {
				size_t portion = GetPortion(from, bigPortion, ranges[id].till);
				AddDataToNsTx(*rx, from, portion, ranges[id].data);
				expectedTotalItems += portion;
				++totalTxs;
				from += portion;
				std::this_thread::yield();
			}
		},
		3);
	writeThreads.emplace_back(
		[&](int id) {
			size_t from = ranges[id].from;
			startWriting.arrive_and_wait();
			for (size_t i = 0; i < 2; ++i) {
				size_t portion = GetPortion(from, hugePortion, ranges[id].till);
				AddDataToNsTx(*rx, from, portion, ranges[id].data);
				expectedTotalItems += portion;
				++totalTxs;
				from += portion;
				std::this_thread::yield();
			}
		},
		4);

	for (auto& it : writeThreads) {
		it.join();
	}
	stop = true;
	for (auto& it : readThreads) {
		it.join();
	}

	auto ValidateData = [&] {
		QueryResults qr;
		err = rx->Select(Query(default_namespace), qr);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(expectedTotalItems.load(), hugePortion);
		ASSERT_EQ(qr.Count(), expectedTotalItems.load());
#if !RX_WITH_SLOW_RUNTIME
		ASSERT_EQ(qr.Count(), ranges.back().till);
#endif	// !RX_WITH_SLOW_RUNTIME
		for (auto it : qr) {
			auto item = it.GetItem(false);
			int id = static_cast<size_t>(item[kFieldId].As<int>());
			bool idIsCorrect = false;
			for (auto& it : ranges) {
				if (id >= it.from && id < it.till) {
					auto data = item[kFieldData].As<std::string>();
					auto data1 = item[kFieldData1].As<std::string>();
					auto data2 = item[kFieldData2].As<std::string>();

					ASSERT_EQ(data, fmt::format("{}_{}_{}", kFieldData, it.data, id));
					ASSERT_EQ(data1, fmt::format("{}_{}_{}", kFieldData1, it.data, id));
					ASSERT_EQ(data2, fmt::format("{}_{}_{}", kFieldData2, it.data, id));
					idIsCorrect = true;
					break;
				}
			}
			ASSERT_TRUE(idIsCorrect) << id;
		}
	};
	auto ValidateStats = [&] {
		// Basic sanity check
		auto stats = GetTxPerfStats(*rx, default_namespace);
		EXPECT_EQ(stats.totalCount, totalTxs.load());
		EXPECT_GT(stats.totalCopyCount, 1);	 // Expecting at least 2 copies
		EXPECT_LT(stats.totalCopyCount, stats.totalCount);
		EXPECT_EQ(stats.minStepsCount, smallPortion);
		EXPECT_EQ(stats.maxStepsCount, hugePortion);
		EXPECT_GT(stats.avgStepsCount, stats.minStepsCount);
		EXPECT_LT(stats.avgStepsCount, stats.maxStepsCount);

		EXPECT_GT(stats.minPrepareTimeUs, 0);
		EXPECT_GT(stats.avgPrepareTimeUs, stats.minPrepareTimeUs);
		EXPECT_GT(stats.maxPrepareTimeUs, stats.avgPrepareTimeUs);

		EXPECT_GT(stats.minCommitTimeUs, 0);
		EXPECT_GT(stats.avgCommitTimeUs, stats.minCommitTimeUs);
		EXPECT_GT(stats.maxCommitTimeUs, stats.avgCommitTimeUs);

		EXPECT_GT(stats.minCopyTimeUs, 0);
		EXPECT_GT(stats.avgCopyTimeUs, stats.minCopyTimeUs);
		EXPECT_GT(stats.maxCopyTimeUs, stats.avgCopyTimeUs);
	};

	ValidateData();
	ValidateStats();

	// Check data after storage reload
	rx = std::make_unique<Reindexer>();
	err = rx->Connect(kDsn);
	ASSERT_TRUE(err.ok()) << err.what();
	ValidateData();
}

TEST_F(TransactionApi, ConcurrentCopyingTxWithDeadlines) {
	constexpr std::string_view kNs = "tx_copy_deadlines";
	constexpr int kWriters = 3;
	constexpr int kTxItems = 10;
#if RX_WITH_SLOW_RUNTIME
	constexpr int kInitialItems = 200;
	constexpr int kTxPerWriter = 10;
#else
	constexpr int kInitialItems = 1000;
	constexpr int kTxPerWriter = 50;
#endif

	rt.EnablePerfStats(*rt.reindexer);
	rt.OpenNamespace(kNs, StorageOpts().Enabled(false));
	rt.DefineNamespaceDataset(kNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});
	for (int id = 0; id < kInitialItems; ++id) {
		rt.UpsertJSON(kNs, fmt::format(R"j({{"id":{}}})j", id));
	}
	ASSERT_GT(
		rt.Update(Query(reindexer::kConfigNamespace).Set("namespaces[*].tx_size_to_always_copy", 1).Where("type", CondEq, "namespaces")),
		0);

	std::array<std::vector<int>, kWriters> committedIds;
	std::vector<std::thread> writers;
	writers.reserve(kWriters);
	for (int w = 0; w < kWriters; ++w) {
		writers.emplace_back([&, w] {
			for (int i = 0; i < kTxPerWriter; ++i) {
				const int firstId = kInitialItems + (w * kTxPerWriter + i) * kTxItems;
				auto tx = rt.NewTransaction(kNs);
				for (int id = firstId; id < firstId + kTxItems; ++id) {
					auto item = tx.NewItem();
					item["id"] = id;
					ASSERT_TRUE(tx.Upsert(std::move(item)).ok());
				}
				QueryResults qr;
				// Allow the first round to publish copies even on slow builds.
				const auto timeout = i == 0 ? std::chrono::seconds(5) : std::chrono::milliseconds(1 + rand() % 5);
				const auto err = rt.reindexer->WithTimeout(timeout).CommitTransaction(tx, qr);
				if (err.ok()) {
					for (int id = firstId; id < firstId + kTxItems; ++id) {
						committedIds[w].push_back(id);
					}
				} else {
					ASSERT_TRUE(err.code() == errTimeout || err.code() == errCanceled) << err.what();
				}
			}
		});
	}
	for (auto& th : writers) {
		th.join();
	}

	EXPECT_GT(GetTxPerfStats(*rt.reindexer, kNs).totalCopyCount, 0);
	// Copying may start even when every commit later times out, so require at least one successful commit.
	bool hasSuccessfulCommit = false;
	for (const auto& ids : committedIds) {
		if (ids.empty()) {
			continue;
		}
		hasSuccessfulCommit = true;
		EXPECT_EQ(rt.Select(Query(kNs).Where("id", CondSet, ids)).Count(), ids.size());
	}
	EXPECT_TRUE(hasSuccessfulCommit);
}

TEST_F(TransactionApi, IndexesOptimizeTest) {
	// Perform select to trick ns copy heuristic - it expecting at least one select query
	auto qr = rt.Select(Query(default_namespace));
	ASSERT_EQ(0, qr.Count());
	// Add 15000 items to ns. With default settings this should call
	// transaction with ns copy & atomic change
	AddDataToNsTx(*rt.reindexer, 0, 15000, "data");
	// Fetch optimization state
	qr = rt.Select(Query(reindexer::kMemStatsNamespace).Where("name", CondEq, default_namespace));
	ASSERT_EQ(1, qr.Count());

	// Ensure, that ns indexes is in optimized state immediately after tx done
	bool optimization_completed = qr.begin().GetItem(false)["optimization_completed"].Get<bool>();
	ASSERT_EQ(true, optimization_completed);
}

#if defined(__GNUC__) && !defined(__clang__) && defined(REINDEX_WITH_TSAN)
#pragma GCC diagnostic pop
#endif

TEST_F(TransactionApi, ConcurrentTwoFloatVectorUpdateTest) {
#if RX_WITH_SLOW_RUNTIME
	static constexpr bool kIsRelease = false;
#else
	static constexpr bool kIsRelease = true;
#endif
	static const size_t kDataSize = kIsRelease ? 10'326 : 1'326;
	static const size_t kDim = kIsRelease ? 1000 : 10;
	static const size_t kTxBatchSize = kIsRelease ? 1000 : 200;
	static const std::string kIndexName1 = "hnsw1";
	static const std::string kIndexName2 = "hnsw2";

	auto addIndex = [this](const std::string& indexName) {
		rt.AddIndex(
			default_namespace,
			reindexer::IndexDef{indexName,
								{indexName},
								IndexHnsw,
								IndexOpts{}.SetFloatVector(IndexHnsw, FloatVectorIndexOpts{}
																		  .SetStartSize(kDataSize)
																		  .SetMetric(reindexer::VectorMetric::Cosine)
																		  .SetMultithreading(MultithreadingMode::MultithreadTransactions)
																		  .SetM(16)
																		  .SetEfConstruction(200)
																		  .SetDimension(kDim))});
	};

	addIndex(kIndexName1);
	addIndex(kIndexName2);

	auto points = [] {
		std::vector<reindexer::FloatVector> res;
		res.reserve(kDataSize);

		for (size_t i = 0; i < kDataSize; ++i) {
			auto point = reindexer::FloatVector::CreateNotInitialized(reindexer::FloatVectorDimension(kDim));
			for (size_t j = 0; j < kDim; ++j) {
				point.RawData()[j] = float(rand() % 10'000) / 10'000;
			}
			res.emplace_back(std::move(point));
		}
		return res;
	}();

	const size_t kNumTxThreads = 3;
	std::atomic<size_t> nextBatch{0};
	const size_t numBatches = (kDataSize + kTxBatchSize - 1) / kTxBatchSize;

	auto worker = [&]() {
		while (true) {
			size_t batchId = nextBatch.fetch_add(1, std::memory_order_relaxed);
			if (batchId >= numBatches) {
				break;
			}

			size_t begin = batchId * kTxBatchSize;
			size_t end = std::min(begin + kTxBatchSize, kDataSize);

			auto tx = rt.NewTransaction(default_namespace);
			size_t cnt = 0;

			for (size_t itemId = begin; itemId < end; ++itemId) {
				auto txItem = tx.NewItem();
				txItem["id"] = int64_t(itemId);
				auto view = points[itemId].View();
				txItem[kIndexName1] = view;
				txItem[kIndexName2] = view;

				ASSERT_TRUE(tx.Insert(std::move(txItem)).ok());
				++cnt;
			}

			auto qr = rt.CommitTransaction(tx);
			ASSERT_EQ(qr.Count(), cnt);
		}
	};

	std::vector<std::thread> threads;
	threads.reserve(kNumTxThreads);
	for (size_t i = 0; i < kNumTxThreads; ++i) {
		threads.emplace_back(worker);
	}
	for (auto& th : threads) {
		th.join();
	}

	auto qr = rt.Select(Query(default_namespace).Sort("id", SortOrder::Asc).SelectAllFields());

	ASSERT_EQ(qr.Count(), kDataSize);

	int id = 0;
	for (auto it = qr.begin(); it != qr.end(); ++it) {
		auto item = (*it).GetItem();
		auto fv = item[kIndexName1].template As<reindexer::ConstFloatVectorView>().Span();
		auto fvQ = item[kIndexName2].template As<reindexer::ConstFloatVectorView>().Span();

		ASSERT_EQ(fvQ.size(), kDim);
		ASSERT_EQ(fv.size(), kDim);

		auto point = points[id].Span();
		for (size_t i = 0; i < kDim; ++i) {
			ASSERT_TRUE(reindexer::fp::EqualWithinULPs(fv[i], point[i]));
			ASSERT_TRUE(reindexer::fp::EqualWithinULPs(fvQ[i], point[i]));
		}
		++id;
	}
}

TEST_F(TransactionApi, DeleteRejectsReorderedCompositePK) {
	constexpr std::string_view kNs = "tx_reordered_composite_pk";
	rt.OpenNamespace(kNs, StorageOpts().Enabled(false));
	rt.AddIndex(kNs, {"a", "hash", "int", IndexOpts()});
	rt.AddIndex(kNs, {"b", "hash", "int", IndexOpts()});
	rt.AddIndex(kNs, {"pk", {"a", "b"}, "hash", "composite", IndexOpts().PK()});
	constexpr std::string_view kItem = R"({"a":1,"b":2})";
	rt.UpsertJSON(kNs, kItem);

	auto tx = rt.NewTransaction(kNs);
	auto item = tx.NewItem();
	ASSERT_TRUE(item.FromJSON(kItem).ok());
	ASSERT_TRUE(tx.Delete(std::move(item)).ok());
	rt.UpdateIndex(kNs, {"pk", {"b", "a"}, "hash", "composite", IndexOpts().PK()});

	QueryResults qr;
	const auto err = rt.reindexer->CommitTransaction(tx, qr);
	EXPECT_EQ(err.code(), errNotValid) << err.what();
	EXPECT_NE(err.whatStr().find("PK metadata is outdated"), std::string::npos) << err.what();
	EXPECT_EQ(rt.Select(Query(kNs).Where("a", CondEq, 1).Where("b", CondEq, 2)).Count(), 1);
}

TEST_F(TransactionApi, TxPreceptsDoNotReuseSourceCJSON) {
	const std::string kStoragePath = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "TransactionApi/TxPreceptsCJSON");
	rt.reindexer.reset();
	std::ignore = reindexer::fs::RmDirAll(kStoragePath);
	rt.reindexer = std::make_shared<Reindexer>();
	rt.Connect("builtin://" + kStoragePath);

	const std::string kNs = "tx_cjson_precepts";
	rt.OpenNamespace(kNs);
	// Non-indexed SERIAL: FromCJSON caches the source document, and precept evaluation must drop that cache
	// (via ModifyField) so storage does not persist serial=0. Indexed precepts go through SetField(), which also drops it.
	rt.DefineNamespaceDataset(
		kNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"data", "hash", "string", IndexOpts(), 0}});

	std::string cjson;
	{
		auto src = rt.NewItem(kNs);
		ASSERT_TRUE(src.FromJSON(R"j({"id":1,"data":"with_precept","serial":0})j").ok());
		cjson = src.GetCJSON(true);
	}
	{
		auto item = rt.NewItem(kNs);
		ASSERT_TRUE(item.FromCJSON(cjson).ok());
		item.SetPrecepts({"serial=SERIAL()"});
		auto tx = rt.NewTransaction(kNs);
		ASSERT_TRUE(tx.Upsert(std::move(item)).ok());
		std::ignore = rt.CommitTransaction(tx);
	}

	// Drops the in-memory payloads, so the check below reads whatever the commit has written into the storage
	rt.CloseNamespace(kNs);
	rt.OpenNamespace(kNs);

	EXPECT_EQ(rt.Select(Query(kNs).Where("serial", CondEq, 1)).Count(), 1);
}

TEST_F(TransactionApi, TxQueryStepsSeePrecedingSteps) {
	const std::string kNs = "tx_query_after_items";
	rt.OpenNamespace(kNs);
	rt.DefineNamespaceDataset(
		kNs, {IndexDeclaration{"id", "tree", "int", IndexOpts().PK(), 0}, IndexDeclaration{"data", "tree", "string", IndexOpts(), 0}});

	constexpr int kInitial = 100;
	for (int i = 0; i < kInitial; ++i) {
		rt.UpsertJSON(kNs, fmt::format(R"j({{"id":{},"data":"old"}})j", i));
	}
	// Sort orders have to be built for the sorted query step below to rely on them
	rt.AwaitIndexOptimization(kNs);
	// Warm up the query count cache
	ASSERT_EQ(rt.Select(Query(kNs).CachedTotal().Limit(0)).TotalCount(), kInitial);

	constexpr int kInserted = 3;
	auto tx = rt.NewTransaction(kNs);
	for (int i = kInitial; i < kInitial + kInserted; ++i) {
		auto item = tx.NewItem();
		ASSERT_TRUE(item.FromJSON(fmt::format(R"j({{"id":{},"data":"old"}})j", i)).ok());
		ASSERT_TRUE(tx.Upsert(std::move(item)).ok());
	}
	// Sorted query step: its sort orders were invalidated by the item steps above
	ASSERT_TRUE(tx.Modify(Query(kNs).Where("data", CondEq, "old").Sort("data", SortOrder::Asc).Set("data", "new")).ok());
	// Second query step: this one runs over the state, invalidated by the query step above
	ASSERT_TRUE(tx.Modify(Query(kNs).Where("id", CondEq, kInitial).Delete()).ok());
	std::ignore = rt.CommitTransaction(tx);

	constexpr int kExpected = kInitial + kInserted - 1;
	EXPECT_EQ(rt.Select(Query(kNs).Where("data", CondEq, "new")).Count(), kExpected);
	EXPECT_EQ(rt.Select(Query(kNs).CachedTotal().Limit(0)).TotalCount(), kExpected);
}

}  // namespace reindexer_tests
