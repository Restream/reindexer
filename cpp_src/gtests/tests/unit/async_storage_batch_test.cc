#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include "async_storage_test_helpers.h"
#include "core/namespace/asyncstorage.h"
#include "gtest/gtest.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;
using namespace std::chrono_literals;
using StorageAccess = NamespaceStorageTestAccess;
using datastorage::UpdatesCollection;

constexpr size_t kHeaderSize = 12;
// One-byte keys and values used in the queue statistics tests.
constexpr size_t kPutSize = UpdatesCollection::kMaxPutOverhead + 2;
constexpr size_t kRemoveSize = UpdatesCollection::kMaxRemoveOverhead + 1;
constexpr size_t kPutBatchSize = kHeaderSize + kPutSize;
constexpr size_t kRemoveBatchSize = kHeaderSize + kRemoveSize;

class [[nodiscard]] AsyncStorageBatchTest : public ::testing::Test {
protected:
	std::shared_ptr<RecordStorage> backend_ = std::make_shared<RecordStorage>();
	AsyncStorage storage_{backend_};
};

TEST_F(AsyncStorageBatchTest, BatchStatsExcludeInFlightBatchAndIncludeConcurrentWrites) {
	storage_.Write("a", "b");
	EXPECT_EQ(storage_.GetBatchStats().bytes, kPutBatchSize);
	backend_->BeforeNextWrite([&] {
		EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
		EXPECT_EQ(storage_.GetBatchStats().updates, 0);
		storage_.Remove("a");
		EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize);
		EXPECT_EQ(storage_.GetBatchStats().updates, 1);
		EXPECT_EQ(storage_.GetFlushPerfStat().totalCount, 0);
	});
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize);
	EXPECT_EQ(storage_.GetBatchStats().updates, 1);
	storage_.Flush(StorageFlushOpts{});
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
	EXPECT_EQ(storage_.GetBatchStats().updates, 0);
	EXPECT_EQ(storage_.GetFlushPerfStat().totalCount, 2);
	EXPECT_EQ(storage_.GetFlushPerfStat().totalFlushedUpdatesCount, 2);
}

TEST_F(AsyncStorageBatchTest, FailedBatchRestoresQueueStatsAlongsideConcurrentWrites) {
	storage_.Write("a", "b");
	backend_->BeforeNextWrite([&] {
		storage_.Remove("a");
		EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize);
		EXPECT_EQ(storage_.GetBatchStats().updates, 1);
	});
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(storage_.Flush(StorageFlushOpts{}), Error);
	EXPECT_EQ(storage_.GetBatchStats().bytes, kPutBatchSize + kRemoveBatchSize);
	EXPECT_EQ(storage_.GetBatchStats().updates, 2);
	storage_.Write("k", "v");
	EXPECT_EQ(storage_.GetBatchStats().bytes, kPutBatchSize + kRemoveBatchSize + kPutSize);
	backend_->BeforeNextWrite([&] {
		EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize + kPutSize);
		EXPECT_EQ(storage_.GetBatchStats().updates, 2);
	});
	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
	EXPECT_EQ(storage_.GetBatchStats().updates, 0);
	EXPECT_EQ(storage_.GetFlushPerfStat().totalFlushedUpdatesCount, 3);
}

TEST_F(AsyncStorageBatchTest, ForcedFlushRespectsBatchingAndSkipsTheInFlightBatch) {
	storage_.SetForceFlushLimit(1);
	storage_.Write("k", "v");
	{
		auto advice = storage_.AdviceBatching();
		storage_.TryForceFlush();
		EXPECT_EQ(storage_.GetFlushPerfStat().totalCount, 0);
		EXPECT_EQ(storage_.GetBatchStats().bytes, kPutBatchSize);
	}
	std::future<void> writer;
	backend_->BeforeNextWrite([&] {
		EXPECT_EQ(storage_.GetBatchStats().updates, 0);
		// The only operation is already being written. The caller must not wait for this flush.
		writer = std::async(std::launch::async, [&] { storage_.TryForceFlush(); });
		EXPECT_EQ(writer.wait_for(5s), std::future_status::ready);
	});
	storage_.TryForceFlush();
	writer.get();
	EXPECT_EQ(storage_.GetFlushPerfStat().totalCount, 1);
	EXPECT_EQ(storage_.GetFlushPerfStat().totalFlushedUpdatesCount, 1);
	EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
}

TEST_F(AsyncStorageBatchTest, FlushStatsCountSuccessfulBatchesOnceAcrossRetries) {
	storage_.SetFlushChunkSizeBytes(1);
	storage_.Write("k", "v");
	storage_.Remove("k");
	storage_.Write("k", "v");
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(storage_.Flush(StorageFlushOpts{}), Error);
	EXPECT_EQ(storage_.GetFlushPerfStat().totalCount, 0);
	EXPECT_EQ(storage_.GetBatchStats().bytes, 2 * kPutBatchSize + kRemoveBatchSize);
	EXPECT_EQ(storage_.GetBatchStats().updates, 3);

	backend_->BeforeNextWrite([&] {
		EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize + kPutBatchSize);
		EXPECT_EQ(storage_.GetBatchStats().updates, 2);
		backend_->BeforeNextWrite([&] { backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite); });
	});
	EXPECT_THROW(storage_.Flush(StorageFlushOpts{}.WithImmediateReopen()), Error);
	EXPECT_EQ(storage_.GetBatchStats().bytes, kRemoveBatchSize + kPutBatchSize);
	EXPECT_EQ(storage_.GetBatchStats().updates, 2);
	EXPECT_EQ(storage_.GetFlushPerfStat().lastFlushedUpdatesCount, 1);

	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
	EXPECT_EQ(storage_.GetBatchStats().updates, 0);
	const auto perf = storage_.GetFlushPerfStat();
	EXPECT_EQ(perf.totalCount, 2);
	EXPECT_EQ(perf.totalFlushedUpdatesCount, 3);
	EXPECT_EQ(perf.lastFlushedUpdatesCount, 2);
}

TEST_F(AsyncStorageBatchTest, CopyInheritsPendingBatchesAndFlushHistory) {
	storage_.Write("k", "v");
	storage_.Flush(StorageFlushOpts{});
	storage_.Write("a", "b");
	auto lock = storage_.LockForCopy();
	AsyncStorage copy{std::as_const(storage_), lock};
	copy.Remove("k");
	EXPECT_EQ(copy.GetBatchStats().bytes, kRemoveBatchSize);
	copy.InheritUpdatesFrom(storage_, lock);
	lock.unlock();
	EXPECT_EQ(storage_.GetBatchStats().bytes, 0);
	EXPECT_EQ(storage_.GetBatchStats().updates, 0);
	EXPECT_EQ(copy.GetBatchStats().bytes, kPutBatchSize + kRemoveBatchSize);
	EXPECT_EQ(copy.GetBatchStats().updates, 2);
	copy.Write("c", "d");
	EXPECT_EQ(copy.GetBatchStats().bytes, kPutBatchSize + kRemoveBatchSize + kPutSize);
	copy.Flush(StorageFlushOpts{});
	EXPECT_EQ(copy.GetBatchStats().bytes, 0);
	EXPECT_EQ(copy.GetFlushPerfStat().totalCount, 2);
	EXPECT_EQ(copy.GetFlushPerfStat().totalFlushedUpdatesCount, 4);
}

TEST_F(AsyncStorageBatchTest, ByteLimitChecksEstimatedSizeBeforePutAndRemove) {
	storage_.SetFlushChunkSizeBytes(64);
	// The 12-byte header and two 26-byte Put estimates exactly fill the chunk.
	storage_.Write("a", std::string(14, 'x'));
	storage_.Write("b", std::string(14, 'y'));
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{64}));
	EXPECT_EQ(storage_.GetBatchStats().bytes, 64);
	storage_.Write("c", std::string(23, 'z'));
	storage_.Write("d", std::string(23, 'w'));
	storage_.Remove(std::string(24, 'k'));
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{64, 47, 47}));
	storage_.Remove("a");
	EXPECT_EQ(backend_->Attempts(), 0);
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(backend_->Attempts(), 4);
	backend_->ExpectBody("b", std::string(14, 'y'));
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "a", value).code(), errNotFound);
}

TEST_F(AsyncStorageBatchTest, ByteLimitReservesDifferentOverheadsForEmptyPutAndRemove) {
	storage_.SetFlushChunkSizeBytes(165);
	storage_.Write("a", std::string(132, 'x'));
	// With 9 bytes left a Remove would fit, but a Put with an empty value needs a budget of 12.
	storage_.Write("b", "");
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{156}));
	storage_.Remove(std::string(128, 'k'));
	// The chunk now holds 158 bytes, leaving exactly 7 for the next Remove.
	storage_.Remove("c");
	storage_.Write("d", "");
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{156, 165}));
}

TEST_F(AsyncStorageBatchTest, OversizedOperationIsIsolatedEvenForSubHeaderLimit) {
	storage_.SetFlushChunkSizeBytes(64);
	storage_.Remove("k");
	storage_.Write("k", std::string(41, 'x'));
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{kRemoveBatchSize, 65}));
	storage_.SetFlushChunkSizeBytes(1);
	storage_.Remove("k");
	storage_.Write("k", "v");
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{kRemoveBatchSize, 65, kRemoveBatchSize, kPutBatchSize}));
	EXPECT_EQ(backend_->Attempts(), 0);
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(backend_->Attempts(), 4);
	backend_->ExpectBody("k", "v");
}

TEST_F(AsyncStorageBatchTest, LimitChangesApplyToNextOperationOnly) {
	storage_.Write("a", std::string(100, 'x'));
	storage_.SetFlushChunkSizeBytes(64);
	EXPECT_TRUE(StorageAccess::FinishedSizes(storage_).empty());
	storage_.Write("b", std::string(22, 'y'));
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{124}));
	storage_.SetFlushChunkSizeBytes(128);
	storage_.Write("c", std::string(50, 'z'));
	storage_.SetFlushChunkSizeBytes(0);
	storage_.Write("d", std::string(200, 'w'));
	EXPECT_EQ(StorageAccess::FinishedSizes(storage_), (std::vector<size_t>{124}));
	backend_->BeforeNextWrite([&] { storage_.SetFlushChunkSizeBytes(1); });
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(backend_->Attempts(), 2);
	backend_->ExpectBody("d", std::string(200, 'w'));
}

TEST_F(AsyncStorageBatchTest, OperationCountStillLimitsChunks) {
	for (const auto limit : {0u, 1024u * 1024u}) {
		storage_.SetFlushChunkSizeBytes(limit);
		for (uint32_t i = 0; i < AsyncStorage::kFlushChunckSize; ++i) {
			storage_.Remove("k");
		}
		EXPECT_EQ(StorageAccess::FinishedSizes(storage_),
				  (std::vector<size_t>{kHeaderSize + kRemoveSize * AsyncStorage::kFlushChunckSize}));
		storage_.Flush(StorageFlushOpts{});
	}
}

TEST_F(AsyncStorageBatchTest, RecyclingTracksLifetimePeakAndExactPoolBudget) {
	constexpr size_t kLimit = 8 * 1024 * 1024;
	const std::string value(kLimit - kHeaderSize - UpdatesCollection::kMaxPutOverhead - 1, 'x');
	storage_.SetFlushChunkSizeBytes(1);
	storage_.Write("a", value);
	storage_.Write("b", value);
	const auto rejected = StorageAccess::CurrentBatch(storage_);
	storage_.Remove("a");
	storage_.Flush(StorageFlushOpts{});
	EXPECT_TRUE(rejected.expired());
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 2 * kLimit);
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 2);

	storage_.Remove("b");
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), kLimit);
	storage_.Remove("c");
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 0);
	const auto reused = StorageAccess::CurrentBatch(storage_);
	storage_.Remove("d");
	storage_.Flush(StorageFlushOpts{});
	// The two reused buffers each still count as 8 MiB. Only one fits alongside the small batch.
	EXPECT_TRUE(reused.expired());
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 2);
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), kLimit + kRemoveBatchSize);
	storage_.Close();
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 0);
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 0);
}

TEST_F(AsyncStorageBatchTest, FailedOversizedBatchIsDestroyedOnlyAfterSuccessfulRetry) {
	// Default chunking still enforces recycling limits. The batch size estimate exceeds 8 MiB by one byte.
	const std::string value(8 * 1024 * 1024 - kHeaderSize - UpdatesCollection::kMaxPutOverhead, 'x');
	storage_.WithProxy(true);
	const auto batch = StorageAccess::CurrentBatch(storage_);
	storage_.Write("a", value);
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(storage_.Flush(StorageFlushOpts{}), Error);
	ASSERT_FALSE(batch.expired());
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 0);
	std::string pending;
	ASSERT_TRUE(storage_.Read(StorageOpts{}, "a", pending).ok());
	EXPECT_EQ(pending, value);
	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(backend_->Attempts(), 2);
	backend_->ExpectBody("a", value);
	EXPECT_TRUE(batch.expired());
	EXPECT_EQ(storage_.GetProxyMemStat(), 0);
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 0);
}

TEST_F(AsyncStorageBatchTest, CopyTakesRecycledBuffersAndKeepsLimitAcrossCommit) {
	storage_.SetFlushChunkSizeBytes(1);
	for (int i = 0; i < 4; ++i) {
		storage_.Remove("k");
	}
	storage_.Flush(StorageFlushOpts{});
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 3);
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 3 * kRemoveBatchSize);
	storage_.Write("k", "source");
	const auto lockAttempts = backend_->Attempts();
	auto lock = storage_.LockForCopy();
	AsyncStorage copy{std::as_const(storage_), lock};
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 0);
	EXPECT_EQ(StorageAccess::PoolCount(storage_), 0);
	EXPECT_EQ(StorageAccess::PoolBytes(copy), kRemoveBatchSize);
	copy.Write("k", "first");
	EXPECT_EQ(StorageAccess::PoolBytes(copy), 0);
	EXPECT_EQ(StorageAccess::FinishedSizes(copy), (std::vector<size_t>{29}));
	copy.Flush(StorageFlushOpts{});
	EXPECT_EQ(backend_->Attempts(), lockAttempts);
	copy.InheritUpdatesFrom(storage_, lock);
	lock.unlock();
	copy.Write("k", "last");
	EXPECT_EQ(StorageAccess::FinishedSizes(copy), (std::vector<size_t>{30, 29, 28}));
	copy.Flush(StorageFlushOpts{});
	backend_->ExpectBody("k", "last");
	EXPECT_EQ(StorageAccess::PoolBytes(copy), 30 + 29 + 28);
}

TEST_F(AsyncStorageBatchTest, AbandonedCopyReleasesMovedBuffersAndLeavesPendingWrites) {
	const auto freeBatch = StorageAccess::CurrentBatch(storage_);
	storage_.Write("a", "initial");
	storage_.Flush(StorageFlushOpts{});
	storage_.Write("a", "pending");
	{
		auto lock = storage_.LockForCopy();
		AsyncStorage copy{storage_, lock};
		EXPECT_EQ(freeBatch.lock(), StorageAccess::CurrentBatch(copy).lock());
		copy.Write("a", "discard");
	}
	EXPECT_TRUE(freeBatch.expired());
	EXPECT_EQ(StorageAccess::PoolBytes(storage_), 0);
	storage_.Flush(StorageFlushOpts{});
	backend_->ExpectBody("a", "pending");
}

}  // namespace
}  // namespace reindexer_tests
