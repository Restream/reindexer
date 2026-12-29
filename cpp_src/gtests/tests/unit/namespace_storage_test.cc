#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "async_storage_test_helpers.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/tagsmatcher.h"
#include "core/dbconfig.h"
#include "core/function/precomputed_values.h"
#include "core/item.h"
#include "core/namespace/asyncstorage.h"
#include "core/namespace/migrations/pk_migration_service.h"
#include "core/namespace/namespaceimpl.h"
#include "core/namespace/sys_records_storage.h"
#include "core/query/query_impl.h"
#include "core/queryresults/localqueryresults.h"
#include "core/storage/storage_prefixes.h"
#include "gtest/gtest.h"
#include "replication_fake.h"
#include "tools/scope_guard.h"
#include "tools/serilize/serializer.h"
#include "tools/serilize/wrserializer.h"
#include "vendor/fmt/format.h"
#include "vendor/gason/gason.h"

namespace reindexer_tests {

bool NamespaceStorageTestAccess::MigrateToCurrentPK(reindexer::NamespaceImpl& ns) {
	const auto* pk = ns.pkFields();
	assertrx(pk);
	return reindexer::migrations::PKMigrationService{ns}.MigrateToNewPK(*pk);
}

void NamespaceStorageTestAccess::Update(reindexer::NamespaceImpl& ns, const reindexer::Query& query, const reindexer::RdxContext& rdxCtx) {
	reindexer::Error storageError;
	const reindexer::NsContext ctx{rdxCtx, storageError};
	auto lock = ns.dataWLock(rdxCtx);
	reindexer::LocalQueryResults result;
	ns.retainForResults(result);
	reindexer::UpdatesContainer updates;
	ns.doUpdateTr(result, updates, reindexer::Impl(query), ctx, reindexer::functions::PrecomputedValues{});
	constexpr bool tryForceFlush = false;
	ns.replicate(std::move(updates), std::move(lock), tryForceFlush, nullptr, ctx);
}

namespace {

using namespace reindexer;
using SysRecordKey = SysRecordsStorage::Key;
using StorageAccess = NamespaceStorageTestAccess;

class [[nodiscard]] NamespaceStorageTest : public ::testing::Test {
protected:
	static constexpr char kNsName[] = "namespace_storage_test";

	void SetUp() override {
		ns_ = make_intrusive<NamespaceImpl>(kNsName, std::nullopt, replication_, observers_, nullptr);
		StorageAccess::AttachStorage(*ns_, backend_);
		ASSERT_NO_THROW(ns_->AddIndex(IndexDef{"id", "hash", "int", IndexOpts{}.PK()}, ctx_));
		replication_.updates.clear();
	}
	void TearDown() override {
		if (ns_) {
			ASSERT_NO_THROW(StorageAccess::RecoverStorage(*ns_));
			ns_.reset();
		}
	}
	void upsert(std::string_view json) {
		auto item = ns_->NewItem(ctx_);
		const auto err = item.FromJSON(json);
		if (!err.ok()) {
			throw err;
		}
		ns_->Upsert(item, ctx_);
	}
	void expectReplicated(updates::URType type) {
		EXPECT_NE(std::find(replication_.updates.begin(), replication_.updates.end(), type), replication_.updates.end());
		replication_.updates.clear();
	}
	void destroyAndExpectFlushed() {
		WrSerializer replState;
		JsonBuilder builder{replState};
		ns_->GetReplState(ctx_).GetJSON(builder);
		builder.End();

		// Destroy with pending writes: recovering storage beforehand would hide a skipped destructor flush.
		ns_.reset();
		EXPECT_EQ(backend_->ReopenAttempts(), 1);
		EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 1);
		std::string content;
		ASSERT_TRUE(backend_->Read(StorageOpts{}, "repl", content).ok());
		EXPECT_EQ(content, replState.Slice());
		ASSERT_TRUE(backend_->Read(StorageOpts{}, "tags", content).ok());
		TagsMatcher tags;
		Serializer ser{content};
		ASSERT_NO_THROW(tags.deserialize(ser));
		EXPECT_FALSE(tags.name2tag("new_field").IsEmpty());
	}
	ReplicationFake replication_;
	UpdatesObservers observers_{"namespace_storage_db", replication_, 1 << 20};
	std::shared_ptr<RecordStorage> backend_ = std::make_shared<RecordStorage>();
	NamespaceImpl::Ptr ns_;
	RdxContext ctx_;
};

TEST_F(NamespaceStorageTest, AppliedChangesAreQueuedAndReplicatedBeforeReportingStorageError) {
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(upsert(R"json({"id":1,"new_field":10})json"), Error);
	EXPECT_EQ(ns_->GetItemsCount(), 1);
	expectReplicated(updates::URType::ItemUpsert);
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
	ASSERT_NO_THROW(StorageAccess::RecoverStorage(*ns_));
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 1);

	backend_->FailNextWrite(RecordStorage::Failure::AfterWrite);
	EXPECT_THROW(StorageAccess::Update(*ns_, Query{kNsName}.Set("another_field", 20), ctx_), Error);
	expectReplicated(updates::URType::ItemUpdate);
	ASSERT_NO_THROW(StorageAccess::RecoverStorage(*ns_));

	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(ns_->AddIndex(IndexDef{"new_field", "hash", "int", IndexOpts{}}, ctx_), Error);
	expectReplicated(updates::URType::IndexAdd);
	const auto definition = ns_->GetDefinition(ctx_);
	EXPECT_TRUE(std::any_of(definition.indexes.begin(), definition.indexes.end(),
							[](const IndexDef& index) { return index.Name() == "new_field"; }));
	ASSERT_NO_THROW(StorageAccess::RecoverStorage(*ns_));
}

TEST_F(NamespaceStorageTest, ReplicationStateWriteFailureDoesNotBlockTtl) {
	ASSERT_NO_THROW(ns_->AddIndex(IndexDef{"expires", {"expires"}, "ttl", "int64", IndexOpts{}, 1}, ctx_));
	ASSERT_NO_THROW(upsert(R"json({"id":1,"expires":1})json"));
	// Changing server ID schedules replication state for background persistence.
	DBConfigProvider config;
	gason::JsonParser parser;
	const auto err = config.FromJSON(parser.Parse(R"json({"replication":{"server_id":1}})json"));
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_NO_THROW(ns_->OnConfigUpdated(config, ctx_));
	ASSERT_GT(StorageAccess::ReplStateUpdates(*ns_), 0);
	replication_.updates.clear();
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_NO_THROW(ns_->BackgroundRoutine(nullptr));
	EXPECT_EQ(ns_->GetItemsCount(), 0);
	expectReplicated(updates::URType::ItemDelete);
	EXPECT_EQ(backend_->ReopenAttempts(), 0);
	EXPECT_EQ(StorageAccess::ReplStateUpdates(*ns_), 0);
	const auto attempts = backend_->Attempts();
	EXPECT_NO_THROW(ns_->BackgroundRoutine(nullptr));
	EXPECT_EQ(backend_->Attempts(), attempts);
	ASSERT_NO_THROW(StorageAccess::RecoverStorage(*ns_));
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
}

TEST_F(NamespaceStorageTest, DestructorFlushesAfterPreviousStorageError) {
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	EXPECT_THROW(upsert(R"json({"id":1,"new_field":10})json"), Error);
	ASSERT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
	ASSERT_EQ(backend_->ReopenAttempts(), 0);
	destroyAndExpectFlushed();
}

TEST_F(NamespaceStorageTest, DestructorFlushesAfterReplicationStateWriteError) {
	ASSERT_NO_THROW(upsert(R"json({"id":1,"new_field":10})json"));
	ASSERT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
	ASSERT_EQ(backend_->ReopenAttempts(), 0);
	backend_->FailNextWrite(RecordStorage::Failure::BeforeWrite);
	destroyAndExpectFlushed();
}

TEST_F(NamespaceStorageTest, PkMigrationKeepsIncompleteStatusAfterLegacySlotMigration) {
	ASSERT_NO_THROW(upsert(R"json({"id":1})json"));
	WrSerializer legacy;
	legacy.PutUInt64(11);
	legacy.PutUInt8(1);
	ASSERT_TRUE(backend_->Write(StorageOpts{}.Sync(), "pk_migration_status.3", legacy.Slice()).ok());

	backend_->FailWritesWithPrefix(kRxStorageItemPrefix);
	auto resetFailures = MakeScopeGuard([this] {
		backend_->FailRead({});
		backend_->FailWritesWithPrefix({});
	});
	// Snapshot application bypasses the public DDL check that would otherwise read the migration status first.
	backend_->FailRead("pk_migration_status.3");
	const auto attempts = backend_->Attempts();
	EXPECT_FALSE(StorageAccess::MigrateToCurrentPK(*ns_));
	ASSERT_EQ(backend_->Attempts(), attempts);
	backend_->FailRead({});

	// The incomplete marker is durable, then flushing the queued item fails before any cleanup can run.
	EXPECT_FALSE(StorageAccess::MigrateToCurrentPK(*ns_));
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
	std::string value;
	ASSERT_TRUE(backend_->Read(StorageOpts{}, "pk_migration_status", value).ok());
	EXPECT_EQ(value, std::string(1, '\0'));
	for (size_t i = 0; i < 8; ++i) {
		EXPECT_EQ(backend_->Read(StorageOpts{}, "pk_migration_status." + std::to_string(i), value).code(), errNotFound);
	}

	backend_->LoseUnsyncedWrites();
	AsyncStorage reopened{backend_};
	const auto name = ns_->GetName(ctx_);
	const auto persisted = SysRecordsStorage{reopened, name}.Read(SysRecordKey::PkMigrationStatus);
	ASSERT_TRUE(persisted.status.ok()) << persisted.status.what();
	EXPECT_EQ(persisted.content, std::string(1, '\0'));
	EXPECT_TRUE(migrations::PKMigrationService{*ns_}.HasIncompleteMigration());
}

TEST_F(NamespaceStorageTest, NamespaceConfigUpdatesChunkSizeWithoutReopening) {
	DBConfigProvider config;
	const auto apply = [&](std::string_view json) {
		gason::JsonParser parser;
		const auto err = config.FromJSONItem(parser.Parse(json));
		ASSERT_TRUE(err.ok()) << err.what();
		ns_->OnConfigUpdated(config, ctx_);
	};
	const auto setLimit = [&](int bytes) {
		apply(fmt::format(R"({{"type":"namespaces","namespaces":[{{"namespace":"{}","storage_flush_chunk_size_bytes":{}}}]}})", kNsName,
						  bytes));
	};
	const std::string payload(900, 'x');
	size_t id = 0;
	const auto insert = [&](int count) {
		for (int i = 0; i < count; ++i) {
			upsert(fmt::format(R"({{"id":{},"payload":"{}"}})", ++id, payload));
		}
	};
	const auto finished = [&] { return StorageAccess::FinishedChunkUpdateCounts(*ns_); };

	setLimit(1);
	insert(1);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1}));

	setLimit(2 * 1024);
	insert(3);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1, 2}));

	// The third document stays in the active chunk as the limit grows.
	setLimit(4 * 1024);
	insert(6);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1, 2, 4}));

	// The active chunk already holds three documents. Only the next write should close it.
	setLimit(2 * 1024);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1, 2, 4}));
	insert(1);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1, 2, 4, 3}));

	apply(fmt::format(R"({{"type":"namespaces","namespaces":[{{"namespace":"{}"}}]}})", kNsName));
	insert(4);
	EXPECT_EQ(finished(), (std::vector<uint32_t>{1, 2, 4, 3}));
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), 0);
	StorageAccess::RecoverStorage(*ns_);
	EXPECT_EQ(backend_->CountKeys(kRxStorageItemPrefix), id);
}

TEST_F(NamespaceStorageTest, AsyncStorageStatsAndReset) {
	DBConfigProvider config;
	gason::JsonParser parser;
	const auto err = config.FromJSONItem(parser.Parse(R"({"type":"profiling","profiling":{"perfstats":true}})"));
	ASSERT_TRUE(err.ok()) << err.what();
	ns_->OnConfigUpdated(config, ctx_);
	upsert(R"({"id":1})");
	upsert(R"({"id":2})");
	const auto pending = ns_->GetMemStat(ctx_);
	EXPECT_EQ(pending.Storage.asyncUpdatesCount, 2);
	EXPECT_GT(pending.Storage.asyncBatchesSize, 0);
	EXPECT_EQ(pending.Total.inmemoryStorageSize, pending.Storage.proxySize + pending.Storage.asyncBatchesSize);
	StorageAccess::RecoverStorage(*ns_);
	const auto empty = ns_->GetMemStat(ctx_);
	EXPECT_EQ(empty.Storage.asyncUpdatesCount, 0);
	EXPECT_EQ(empty.Storage.asyncBatchesSize, 0);
	EXPECT_EQ(empty.Total.inmemoryStorageSize, empty.Storage.proxySize);
	const auto perf = ns_->GetPerfStat(ctx_).flushes;
	EXPECT_EQ(perf.totalCount, 1);
	EXPECT_EQ(perf.totalFlushedUpdatesCount, 2);
	ns_->ResetPerfStat(ctx_);
	EXPECT_EQ(ns_->GetPerfStat(ctx_).flushes.totalCount, 0);
}

}  // namespace
}  // namespace reindexer_tests
