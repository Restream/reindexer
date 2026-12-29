#include <chrono>
#include <future>
#include <string_view>
#include <tuple>
#include <utility>
#include "core/dbconfig.h"
#include "core/id_type.h"
#include "core/namespace/bgnamespacedeleter.h"
#include "core/namespace/namespace.h"
#include "core/namespace/snapshot/snapshotrecord.h"
#include "core/queryresults/localqueryresults.h"
#include "core/transaction/localtransaction.h"
#include "core/transaction/transaction.h"
#include "gtest/gtest.h"
#include "replication_fake.h"
#include "tools/catch_and_return.h"
#include "vendor/gason/gason.h"
#include "wal/walrecord.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;
using namespace std::chrono_literals;

class [[nodiscard]] NamespaceTransaction : public ::testing::Test {
protected:
	class [[nodiscard]] TestNamespace final : public Namespace {
	public:
		using Namespace::Namespace;
		using Namespace::awaitMainNs;
	};

	void SetUp() override {
		DBConfigProvider config;
		gason::JsonParser parser;
		const auto err = config.FromJSON(
			parser.Parse(R"({"namespaces":[{"namespace":"*","tx_size_to_always_copy":1}],"profiling":{"perfstats":true}})"));
		ASSERT_TRUE(err.ok()) << err.what();
		ns_.OnConfigUpdated(config, ctx_);
		ns_.AddIndex(IndexDef{"id", "hash", "int", IndexOpts{}.PK()}, ctx_);
		replication_.updates.clear();
	}

	LocalTransaction makeTransaction(int id) {
		Transaction tx(ns_.NewTransaction(ctx_));
		if (auto err = tx.Status()) {
			throw err;
		}
		auto item = tx.NewItem();
		item["id"] = id;
		if (auto err = tx.Upsert(std::move(item))) {
			throw err;
		}
		return Transaction::Transform(std::move(tx));
	}

	ReplicationFake replication_;
	UpdatesObservers observers_{"copy_tx_db", replication_, 1 << 20};
	BackgroundNamespaceDeleter deleter_;
	TestNamespace ns_{"copy_tx", std::nullopt, replication_, deleter_, observers_, {}};
	const RdxContext ctx_;
};

TEST_F(NamespaceTransaction, CopyingTxQueuesCommitBeforeConcurrentUpsert) {
	// A writer must wait for CommitTx to enter the queue, but can proceed while replication waits for acknowledgements.
	auto tx = makeTransaction(1);
	const auto original = ns_.GetMainNs();
	auto upsert = [&](milliseconds timeout) -> Error {
		// Reading the published copy must still work while the writer is blocked.
		const RdxDeadlineContext readDeadline(5s);
		auto other = ns_.NewItem(RdxContext{lsn_t{}, &readDeadline});
		other["id"] = 2;
		try {
			const RdxDeadlineContext deadline(timeout);
			ns_.Upsert(other, RdxContext{lsn_t{}, &deadline});
			return {};
		} CATCH_AND_RETURN
	};
	Error firstAttempt;
	lsn_t commitLsn;
	replication_.beforeCommit = [&] { firstAttempt = std::async(std::launch::async, upsert, 50ms).get(); };
	replication_.afterCommit = [&](lsn_t lsn) {
		commitLsn = lsn;
		const auto result = std::async(std::launch::async, upsert, 5s).get();
		EXPECT_TRUE(result.ok()) << result.what();
	};

	LocalQueryResults qr;
	ns_.CommitTransaction(tx, qr, NsContext{ctx_});
	ASSERT_NE(ns_.GetMainNs(), original);
	EXPECT_EQ(firstAttempt.code(), errTimeout) << firstAttempt.what();
	ASSERT_FALSE(commitLsn.isEmpty());
	EXPECT_EQ(ns_.GetReplState(ctx_).lastLsn.Counter(), commitLsn.Counter() + 1);
	ASSERT_EQ(ns_.GetItemsCount(), 2);
	ASSERT_GE(replication_.updates.size(), 2);
	EXPECT_EQ(replication_.updates[replication_.updates.size() - 2], updates::URType::CommitTx);
	EXPECT_EQ(replication_.updates.back(), updates::URType::ItemUpsert);
}

TEST_F(NamespaceTransaction, CopyingTxKeepsPublishedVersionAliveDuringReplication) {
	// Check that a copying commit keeps its published namespace alive while another copy replaces it during replication wait.
	auto first = makeTransaction(1);
	auto second = makeTransaction(2);
	const auto replaceCopy = [&] {
		const RdxDeadlineContext deadline(5s);
		const RdxContext ctx(lsn_t{}, &deadline);
		LocalQueryResults qr;
		ns_.CommitTransaction(second, qr, NsContext{ctx});
		EXPECT_EQ(qr.Count(), 1);
		// Reclaim replaced versions while the first commit is still waiting for replication.
		deleter_.DeleteUnique();
	};
	// afterCommit runs after the publisher releases clonerMtx_, so the second copy can start immediately.
	replication_.afterCommit = [&replaceCopy, firstCommit = true](lsn_t) mutable {
		if (std::exchange(firstCommit, false)) {
			std::async(std::launch::async, replaceCopy).get();
		}
	};

	LocalQueryResults qr;
	ns_.CommitTransaction(first, qr, NsContext{ctx_});
	EXPECT_EQ(qr.Count(), 1);
	EXPECT_EQ(ns_.GetPerfStat(ctx_).transactions.totalCopyCount, 2);
	EXPECT_EQ(ns_.GetItemsCount(), 2);
}

TEST_F(NamespaceTransaction, LateReplicationErrorPreservesConcurrentCopyFlag) {
	auto firstTx = makeTransaction(1);
	auto second = makeTransaction(2);
	auto commit = [this](LocalTransaction& tx) -> Error {
		try {
			LocalQueryResults qr;
			ns_.CommitTransaction(tx, qr, NsContext{ctx_});
			return {};
		} CATCH_AND_RETURN
	};

	std::promise<void> firstQueued, secondCopying;
	replication_.afterCommit = [&](lsn_t) {
		firstQueued.set_value();
		EXPECT_EQ(secondCopying.get_future().wait_for(5s), std::future_status::ready);
		throw Error(errUpdateReplication, "Failed after publishing the first copy");
	};
	// An expired deadline makes awaitMainNs fail only if it needs the cloner lock.
	const RdxDeadlineContext expired(RdxDeadlineContext::ClockT::now_coarse() - 1ms);
	const RdxContext readCtx(lsn_t{}, &expired);
	auto first = std::async(std::launch::async, [&] {
		EXPECT_EQ(commit(firstTx).code(), errUpdateReplication);
		EXPECT_THROW(std::ignore = ns_.awaitMainNs(readCtx), Error);
	});

	ASSERT_EQ(firstQueued.get_future().wait_for(5s), std::future_status::ready);
	const auto published = ns_.GetMainNs();
	replication_.beforeBegin = [&] {
		secondCopying.set_value();
		first.get();
		throw Error(errUpdateReplication, "Failed before publishing the second copy");
	};
	EXPECT_EQ(commit(second).code(), errUpdateReplication);
	// After the second copy fails, the first version must be available without waiting.
	EXPECT_EQ(ns_.awaitMainNs(readCtx), published);
}

TEST_F(NamespaceTransaction, CopyingTxWaitsForInitialLeaderSync) {
	// Initial sync starts after the local transaction was prepared and replaces the namespace before the commit resumes.
	auto tx = makeTransaction(1);
	const auto original = ns_.GetMainNs();
	NamespaceImpl::Ptr synced;
	auto lsn = ns_.GetReplState(ctx_).lastLsn;
	lsn.SetServer(1);
	auto append = [&](SnapshotChunk& chunk, const WALRecord& record) {
		PackedWALRecord packed;
		packed.Pack(record);
		chunk.records.emplace_back(++lsn, std::move(packed));
	};
	auto item = ns_.NewItem(ctx_);
	item["id"] = 2;
	SnapshotChunk plain;
	plain.MarkWAL();
	append(plain, WALRecord{WalRawItem, IdType::Zero(), item.GetCJSON()});

	item["id"] = 3;
	SnapshotChunk txChunk;
	txChunk.MarkWAL();
	txChunk.MarkTx();
	txChunk.MarkLast();
	append(txChunk, WALRecord{WalInitTransaction, IdType::Zero(), true});
	append(txChunk, WALRecord{WalRawItem, IdType::Zero(), item.GetCJSON()});
	append(txChunk, WALRecord{WalCommitTransaction, IdType::Zero(), true});

	auto applySnapshot = [&] {
		// The plain chunk needs the namespace write lock, the transaction chunk also needs clonerMtx_.
		const RdxDeadlineContext deadline(5s);
		const RdxContext syncCtx(lsn_t{}, &deadline);
		syncCtx.WithNoWaitSync();
		constexpr bool kInitialLeaderSync = true;
		ns_.ApplySnapshotChunk(plain, kInitialLeaderSync, syncCtx);
		ns_.ApplySnapshotChunk(txChunk, kInitialLeaderSync, syncCtx);
		synced = ns_.GetMainNs();
	};
	replication_.initialSyncDone = false;
	replication_.onAwaitInitialSync = [this, &applySnapshot](const NamespaceName& name) {
		EXPECT_EQ(std::string_view(name), "copy_tx");
		EXPECT_TRUE(replication_.updates.empty());
		std::async(std::launch::async, applySnapshot).get();
		replication_.initialSyncDone = true;
	};

	LocalQueryResults qr;
	ns_.CommitTransaction(tx, qr, NsContext{ctx_});
	ASSERT_TRUE(synced);
	EXPECT_NE(synced, original);
	EXPECT_NE(ns_.GetMainNs(), synced);
	EXPECT_EQ(synced->GetItemsCount(), 2);
	EXPECT_EQ(ns_.GetItemsCount(), 3);
	EXPECT_EQ(qr.Count(), 1);
	EXPECT_EQ(ns_.GetReplState(ctx_).lastLsn.Counter(), lsn.Counter() + 3);
}

}  // namespace
}  // namespace reindexer_tests
