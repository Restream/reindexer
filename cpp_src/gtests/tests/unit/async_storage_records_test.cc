#include <array>
#include <future>
#include <memory>
#include <string>
#include "async_storage_test_helpers.h"
#include "core/namespace/asyncstorage.h"
#include "core/namespace/namespacename.h"
#include "core/namespace/sys_records_storage.h"
#include "gtest/gtest.h"
#include "tools/scope_guard.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;
using SysRecordKey = SysRecordsStorage::Key;
using namespace std::chrono_literals;

class [[nodiscard]] AsyncStorageRecordsTest : public ::testing::Test {
protected:
	SysRecordsStorage records() { return SysRecordsStorage{storage_, name_}; }
	void seedLegacy() {
		WrSerializer ser;
		ser.PutUInt64(10);
		ser.Write("latest");
		ASSERT_TRUE(backend_->Write(StorageOpts{}.Sync(), "tags.2", ser.Slice()).ok());
		ASSERT_TRUE(backend_->Write(StorageOpts{}.Sync(), "tags", "stale").ok());
	}
	NamespaceName name_{"records_test"};
	std::shared_ptr<RecordStorage> backend_ = std::make_shared<RecordStorage>();
	AsyncStorage storage_{backend_};
};

TEST_F(AsyncStorageRecordsTest, SyncRecordSurvivesLossOfUnsyncedWrites) {
	records().Write("durable", SysRecordKey::TagsMatcher);
	storage_.Write("item", "buffered");
	storage_.Flush(StorageFlushOpts{});
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "durable");
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "item", value).code(), errNotFound);
}

TEST_F(AsyncStorageRecordsTest, FailedRecordWritePropagatesAndBlocksDependentItems) {
	records().Write("old", SysRecordKey::TagsMatcher);
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(records().Write("new", SysRecordKey::TagsMatcher), Error);
	const auto attempts = backend_->Attempts();
	EXPECT_THROW(records().Write("latest", SysRecordKey::TagsMatcher), Error);
	EXPECT_THROW(records().Write("new-schema", SysRecordKey::Schema), Error);
	EXPECT_EQ(backend_->Attempts(), attempts);
	EXPECT_EQ(backend_->ReopenAttempts(), 0);
	backend_->ExpectBody("tags", "old");
	EXPECT_FALSE(records().Read(SysRecordKey::TagsMatcher).status.ok());
	storage_.Write("item", "depends-on-new-tags");
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(storage_.Flush(StorageFlushOpts{}.WithImmediateReopen()), Error);
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "item", value).code(), errNotFound);
	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(backend_->ReopenAttempts(), 2);
	backend_->ExpectBody("tags", "latest");
	backend_->ExpectBody("schema", "new-schema");
	backend_->ExpectBody("item", "depends-on-new-tags");
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "latest");
	backend_->ExpectBody("schema", "new-schema");
}

TEST_F(AsyncStorageRecordsTest, RelatedMetadataDoesNotPartiallyCommitOnFailure) {
	records().Write("old-indexes", SysRecordKey::Indexes);
	records().Write("old-tags", SysRecordKey::TagsMatcher);
	const std::array updates{SysRecordsStorage::Record{.key = SysRecordKey::Indexes, .value = "new-indexes"},
							 SysRecordsStorage::Record{.key = SysRecordKey::TagsMatcher, .value = "new-tags"}};
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(records().Write(updates), Error);
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("indexes", "old-indexes");
	backend_->ExpectBody("tags", "old-tags");
}

TEST_F(AsyncStorageRecordsTest, InterruptedMigrationBeforeWriteCanBeRetried) {
	seedLegacy();
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	const auto failed = records().Read(SysRecordKey::TagsMatcher);
	EXPECT_EQ(failed.status.code(), errLogic);
	EXPECT_STREQ(failed.status.what(), "Injected error before atomic write");
	EXPECT_TRUE(failed.content.empty());
	EXPECT_FALSE(records().Read(SysRecordKey::TagsMatcher).status.ok());
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "stale");
	AsyncStorage reopened{backend_};
	const auto latest = SysRecordsStorage{reopened, name_}.Read(SysRecordKey::TagsMatcher);
	ASSERT_TRUE(latest.status.ok()) << latest.status.what();
	EXPECT_EQ(latest.content, "latest");
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "latest");
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "tags.2", value).code(), errNotFound);
}

TEST_F(AsyncStorageRecordsTest, InterruptedMigrationAfterWriteKeepsNewBodyAndRemovesSlots) {
	seedLegacy();
	backend_->FailNextWrite(RecordStorage::Failure::AfterWrite);
	const auto failed = records().Read(SysRecordKey::TagsMatcher);
	EXPECT_EQ(failed.status.code(), errLogic);
	EXPECT_STREQ(failed.status.what(), "Injected error after atomic write");
	EXPECT_TRUE(failed.content.empty());
	backend_->LoseUnsyncedWrites();
	AsyncStorage reopened{backend_};
	const auto attempts = backend_->Attempts();
	const auto latest = SysRecordsStorage{reopened, name_}.Read(SysRecordKey::TagsMatcher);
	ASSERT_TRUE(latest.status.ok()) << latest.status.what();
	EXPECT_EQ(latest.content, "latest");
	EXPECT_EQ(backend_->Attempts(), attempts);
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "tags.2", value).code(), errNotFound);
}

TEST_F(AsyncStorageRecordsTest, ReadErrorDoesNotFallBackToStaleLegacyBody) {
	seedLegacy();
	backend_->FailRead("tags.3");
	const auto attempts = backend_->Attempts();
	const auto latest = records().Read(SysRecordKey::TagsMatcher);
	EXPECT_FALSE(latest.status.ok());
	EXPECT_EQ(backend_->Attempts(), attempts);
	backend_->ExpectBody("tags", "stale");
}

TEST_F(AsyncStorageRecordsTest, FailedCopyCommitLeavesSourceAndItsQueueUsable) {
	storage_.WithProxy(true);
	records().Write("source-tags", SysRecordKey::TagsMatcher);
	storage_.Write("source-item", "original");
	{
		auto lock = storage_.LockForCopy();
		AsyncStorage copy{storage_, lock};
		SysRecordsStorage{copy, name_}.Write("copy-tags", SysRecordKey::TagsMatcher);
		copy.Remove("source-item");
		copy.Write("copy-item", "uncommitted");
		backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
		EXPECT_THROW(copy.InheritUpdatesFrom(storage_, lock), Error);
		const auto attempts = backend_->Attempts();
		EXPECT_THROW(copy.InheritUpdatesFrom(storage_, lock), Error);
		EXPECT_EQ(backend_->Attempts(), attempts);
		EXPECT_EQ(backend_->ReopenAttempts(), 0);
	}
	ASSERT_TRUE(storage_.IsValid());
	std::string value;
	ASSERT_TRUE(storage_.Read(StorageOpts{}, "source-item", value).ok());
	EXPECT_EQ(value, "original");
	EXPECT_EQ(storage_.Read(StorageOpts{}, "copy-item", value).code(), errNotFound);
	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(backend_->ReopenAttempts(), 1);
	backend_->ExpectBody("tags", "source-tags");
	backend_->ExpectBody("source-item", "original");
	EXPECT_EQ(backend_->Read(StorageOpts{}, "copy-item", value).code(), errNotFound);
}

TEST_F(AsyncStorageRecordsTest, CopyPersistsTagsBeforeItsItemsCanBeFlushed) {
	records().Write("source-tags", SysRecordKey::TagsMatcher);
	auto lock = storage_.LockForCopy();
	AsyncStorage copy{storage_, lock};
	SysRecordsStorage{copy, name_}.Write("copy-tags", SysRecordKey::TagsMatcher);
	copy.Write("copy-item", "committed");
	backend_->ExpectBody("tags", "source-tags");
	copy.InheritUpdatesFrom(storage_, lock);
	lock.unlock();
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "copy-tags");
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "copy-item", value).code(), errNotFound);
	copy.Flush(StorageFlushOpts{});
	backend_->ExpectBody("copy-item", "committed");
}

TEST_F(AsyncStorageRecordsTest, ReplicationStateDoesNotWaitForPendingItems) {
	storage_.Write("item", "pending");
	records().Write("state-with-item", SysRecordKey::ReplState);
	backend_->ExpectBody("repl", "state-with-item");
	std::string value;
	{
		auto batching = storage_.AdviceBatching();
		storage_.Flush(StorageFlushOpts{});
		EXPECT_EQ(backend_->Read(StorageOpts{}, "item", value).code(), errNotFound);
	}
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("repl", "state-with-item");
	storage_.Flush(StorageFlushOpts{});
	backend_->ExpectBody("item", "pending");
}

TEST_F(AsyncStorageRecordsTest, CopyPreservesItemBatchOrderAndRecords) {
	for (size_t i = 0; i <= AsyncStorage::kFlushChunckSize; ++i) {
		storage_.Write("item", "source-" + std::to_string(i));
	}
	records().Write("source-state", SysRecordKey::ReplState);
	auto lock = storage_.LockForCopy();
	AsyncStorage copy{storage_, lock};
	for (size_t i = 0; i <= AsyncStorage::kFlushChunckSize; ++i) {
		copy.Write("item", "copy-" + std::to_string(i));
	}
	SysRecordsStorage{copy, name_}.Write("copy-state", SysRecordKey::ReplState);
	SysRecordsStorage{copy, name_}.Write("new-tags", SysRecordKey::TagsMatcher);
	backend_->ExpectBody("repl", "source-state");
	copy.InheritUpdatesFrom(storage_, lock);
	lock.unlock();
	backend_->ExpectBody("tags", "new-tags");
	backend_->ExpectBody("repl", "copy-state");
	copy.Flush(StorageFlushOpts{});
	backend_->ExpectBody("item", "copy-" + std::to_string(AsyncStorage::kFlushChunckSize));
	backend_->ExpectBody("repl", "copy-state");
}

TEST_F(AsyncStorageRecordsTest, SysRecordWriteDoesNotWaitForItemFlush) {
	storage_.Write("item", "pending");
	std::promise<void> entered, release;
	auto enteredFuture = entered.get_future();
	auto releaseFuture = release.get_future().share();
	backend_->BeforeNextWrite([&] {
		entered.set_value();
		releaseFuture.wait();
	});
	auto flushing = std::async(std::launch::async, [&] { storage_.Flush(StorageFlushOpts{}); });
	auto releaseGuard = MakeScopeGuard([&] { release.set_value(); });
	ASSERT_EQ(enteredFuture.wait_for(5s), std::future_status::ready);
	auto writing = std::async(std::launch::async, [&] { records().Write("new-tags", SysRecordKey::TagsMatcher); });
	const auto writeStatus = writing.wait_for(5s);
	release.set_value();
	releaseGuard.Disable();
	flushing.get();
	writing.get();
	EXPECT_EQ(writeStatus, std::future_status::ready);
	backend_->ExpectBody("item", "pending");
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "new-tags");
}

TEST_F(AsyncStorageRecordsTest, SysRecordFailureDuringItemFlushBlocksFollowingBatch) {
	records().Write("old-tags", SysRecordKey::TagsMatcher);
	for (uint32_t i = 0; i < AsyncStorage::kFlushChunckSize; ++i) {
		storage_.Write("old-item", "old-value");
	}
	std::promise<void> entered, release;
	auto enteredFuture = entered.get_future();
	auto releaseFuture = release.get_future().share();
	backend_->BeforeNextWrite([&] {
		entered.set_value();
		releaseFuture.wait();
	});
	auto flushing = std::async(std::launch::async, [&] { storage_.Flush(StorageFlushOpts{}); });
	auto releaseGuard = MakeScopeGuard([&] { release.set_value(); });
	ASSERT_EQ(enteredFuture.wait_for(5s), std::future_status::ready);
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	auto writing = std::async(std::launch::async, [&] {
		Error status;
		try {
			records().Write("new-tags", SysRecordKey::TagsMatcher);
		} catch (const Error& err) {
			status = err;
		}
		storage_.Write("dependent-item", "depends-on-new-tags");
		return status;
	});
	const auto writeStatus = writing.wait_for(5s);
	release.set_value();
	releaseGuard.Disable();
	EXPECT_THROW(flushing.get(), Error);
	EXPECT_FALSE(writing.get().ok());
	EXPECT_EQ(writeStatus, std::future_status::ready);
	EXPECT_EQ(backend_->ReopenAttempts(), 0);
	backend_->ExpectBody("old-item", "old-value");
	backend_->ExpectBody("tags", "old-tags");
	std::string value;
	EXPECT_EQ(backend_->Read(StorageOpts{}, "dependent-item", value).code(), errNotFound);
	storage_.Flush(StorageFlushOpts{}.WithImmediateReopen());
	EXPECT_EQ(backend_->ReopenAttempts(), 1);
	backend_->ExpectBody("tags", "new-tags");
	backend_->ExpectBody("dependent-item", "depends-on-new-tags");
}

TEST_F(AsyncStorageRecordsTest, ConcurrentRetryCannotOverwriteNewerRecord) {
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(records().Write("older", SysRecordKey::TagsMatcher), Error);
	std::promise<void> entered, release;
	auto enteredFuture = entered.get_future();
	auto releaseFuture = release.get_future().share();
	backend_->BeforeNextWrite([&] {
		entered.set_value();
		releaseFuture.wait();
	});
	auto flushing = std::async(std::launch::async, [&] { storage_.Flush(StorageFlushOpts{}.WithImmediateReopen()); });
	auto releaseGuard = MakeScopeGuard([&] { release.set_value(); });
	ASSERT_EQ(enteredFuture.wait_for(5s), std::future_status::ready);
	std::promise<void> attempting;
	auto attempted = attempting.get_future();
	auto writing = std::async(std::launch::async, [&] {
		attempting.set_value();
		records().Write("newer", SysRecordKey::TagsMatcher);
	});
	attempted.wait();
	EXPECT_EQ(writing.wait_for(50ms), std::future_status::timeout);
	release.set_value();
	releaseGuard.Disable();
	flushing.get();
	writing.get();
	storage_.Flush(StorageFlushOpts{});
	backend_->LoseUnsyncedWrites();
	backend_->ExpectBody("tags", "newer");
}

}  // namespace
}  // namespace reindexer_tests
