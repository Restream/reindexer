#include "core/namespace/namespacestat.h"
#include "core/type_consts.h"
#include "gtests/tools.h"
#include "net/cproto/cproto.h"
#include "net/ev/ev.h"
#include "reindexertestapi.h"
#include "snapshot_api.h"

namespace reindexer_tests {

using reindexer_tests_tools::exceptionWrapper;

const std::string SnapshotTestApi::kDefaultRPCServerAddr = std::string("127.0.0.1:") + std::to_string(SnapshotTestApi::kDefaultRPCPort);

TEST(WALSnapshot, RejectsTruncateWithIncorrectLsn) {
	constexpr std::string_view kNs = "snapshot_truncate";
	ReindexerTestApi<reindexer::Reindexer> source, target;
	for (auto* db : {&source, &target}) {
		db->OpenNamespace(kNs);
		db->AddIndex(kNs, {"id", "hash", "int", IndexOpts().PK()});
		db->UpsertJSON(kNs, R"({"id":1})");
	}

	const auto base = target.GetReplicationState(kNs);
	source.TruncateNamespace(kNs);
	Snapshot snapshot;
	auto err = source.reindexer->GetSnapshot(kNs, SnapshotOpts(ExtendedLsn(base.nsVersion, base.lsn)), snapshot);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_FALSE(snapshot.HasRawData());
	ASSERT_EQ(snapshot.Size(), 1);

	// The target has already used the LSN of the pending TRUNCATE for a different write.
	target.UpsertJSON(kNs, R"({"id":2})");
	const auto before = target.GetReplicationState(kNs);
	ASSERT_EQ(snapshot.LastLSN().Counter(), before.lsn.Counter());

	err = target.reindexer->ApplySnapshotChunk(kNs, snapshot.begin().Chunk());
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_EQ(target.Select(Query(kNs)).Count(), 2);
	const auto after = target.GetReplicationState(kNs);
	EXPECT_EQ(after.lsn, before.lsn);
	EXPECT_EQ(after.checksum, before.checksum);
}

TEST(WALSnapshot, RejectsIncorrectSnapshotWithoutChangingTagsMatcher) {
	constexpr std::string_view kNs = "snapshot_tags_matcher";
	ReindexerTestApi<reindexer::Reindexer> source, target;
	for (auto* db : {&source, &target}) {
		db->OpenNamespace(kNs);
		db->AddIndex(kNs, {"id", "hash", "int", IndexOpts().PK()});
		db->UpsertJSON(kNs, R"({"id":1})");
	}

	const auto base = target.GetReplicationState(kNs);
	const SnapshotOpts opts(ExtendedLsn(base.nsVersion, base.lsn));
	Snapshot unchanged;
	auto err = source.reindexer->GetSnapshot(kNs, opts, unchanged);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_FALSE(unchanged.HasRawData());
	ASSERT_EQ(unchanged.LastLSN(), base.lsn);
	ASSERT_EQ(unchanged.Size(), 1);
	const auto unchangedChunk = unchanged.begin().Chunk();
	err = target.reindexer->ApplySnapshotChunk(kNs, unchangedChunk);
	ASSERT_TRUE(err.ok()) << err.what();

	// A transaction leaves the tags matcher in its own chunk. Reject that chunk before it can rename fields in local documents.
	auto tx = source.NewTransaction(kNs);
	auto item = tx.NewItem();
	err = item.FromJSON(R"({"id":2,"remote":42})");
	ASSERT_TRUE(err.ok()) << err.what();
	err = tx.Upsert(std::move(item));
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_EQ(source.CommitTransaction(tx).Count(), 1);

	Snapshot changed;
	err = source.reindexer->GetSnapshot(kNs, opts, changed);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_FALSE(changed.HasRawData());
	ASSERT_GT(changed.Size(), 1);
	const auto tmChunk = changed.begin().Chunk();
	ASSERT_EQ(tmChunk.Records().size(), 1);
	ASSERT_TRUE((changed.begin() + 1).Chunk().IsTx());

	constexpr std::string_view kLocal = R"({"id":2,"local":17})";
	target.UpsertJSON(kNs, kLocal);
	err = target.reindexer->ApplySnapshotChunk(kNs, unchangedChunk);
	EXPECT_EQ(err.code(), errParams) << err.what();
	err = target.reindexer->ApplySnapshotChunk(kNs, tmChunk);
	EXPECT_EQ(err.code(), errParams) << err.what();

	auto row = target.Select(Query(kNs).Where("id", CondEq, 2));
	ASSERT_EQ(row.Count(), 1);
	EXPECT_EQ(row.begin().GetItem().GetJSON(), kLocal);
}

// ASAN randomly breaks on coroutines here
#ifndef REINDEX_WITH_ASAN
TEST_F(SnapshotTestApi, ForceSyncFromLocalToRemote) {
	// Check if we can apply snapshot from local rx instance to remote rx instance via RPC
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::Reindexer localRx;
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient, localRx);

		InitNS(localRx, kNsName);
		FillData(localRx, kNsName, 0);

		constexpr auto kTimeout = std::chrono::seconds(15);

		// Checking full snapshot
		{
			Snapshot crsn;
			auto err = localRx.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_TRUE(crsn.HasRawData());

			std::string tmpNsName;
			err = rxClient.WithLSN(lsn_t(0, 0))
					  .WithTimeout(kTimeout)
					  .CreateTemporaryNamespace(kNsName, tmpNsName, StorageOpts().Enabled(false));
			ASSERT_TRUE(err.ok()) << err.what();

			for (auto& it : crsn) {
				auto ch = it.Chunk();
				err = rxClient.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(tmpNsName, ch);
				ASSERT_TRUE(err.ok()) << err.what();
			}
			err = rxClient.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).RenameNamespace(tmpNsName, kNsName);
			ASSERT_TRUE(err.ok()) << err.what();
		}
		CompareData(rxClient, localRx);
		CompareWalSnapshots(rxClient, localRx);

		// Checking WAL snapshot
		FillData(localRx, kNsName, 1000);
		{
			auto remoteState = GetNsDataState(rxClient, kNsName);
			Snapshot crsn;
			auto err = localRx.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(remoteState.nsVersion, remoteState.lsn)), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_FALSE(crsn.HasRawData());
			for (auto& it : crsn) {
				auto ch = it.Chunk();
				ASSERT_TRUE(ch.IsWAL());
				ASSERT_FALSE(ch.IsShallow());
				err = rxClient.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(kNsName, ch);
				ASSERT_TRUE(err.ok()) << err.what();
			}
		}
		CompareData(rxClient, localRx);
		CompareWalSnapshots(rxClient, localRx);
	}));
	loop.run();
}

TEST_F(SnapshotTestApi, ForceSyncFromRemoteToLocal) {
	// Check if we can apply snapshot from remote rx instance to local rx instance via RPC
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::Reindexer localRx;
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient, localRx);

		InitNS(rxClient, kNsName);
		FillData(rxClient, kNsName, 0);

		constexpr auto kTimeout = std::chrono::seconds(15);

		// Checking full snapshot
		{
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_TRUE(crsn.HasRawData());
			ASSERT_TRUE(crsn.ClusterOperationStat().has_value());
			ASSERT_EQ(crsn.ClusterOperationStat()->leaderId, -1);
			ASSERT_EQ(crsn.ClusterOperationStat()->role, reindexer::ClusterOperationStatus::Role::None);

			std::string tmpNsName;
			err = localRx.WithLSN(lsn_t(0, 0))
					  .WithTimeout(kTimeout)
					  .CreateTemporaryNamespace(kNsName, tmpNsName, StorageOpts().Enabled(false));
			ASSERT_TRUE(err.ok()) << err.what();

			for (auto& it : crsn) {
				auto& ch = it.Chunk();
				err = localRx.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(tmpNsName, ch);
				ASSERT_TRUE(err.ok()) << err.what();
			}

			err = localRx.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).RenameNamespace(tmpNsName, kNsName);
			ASSERT_TRUE(err.ok()) << err.what();
		}
		CompareData(rxClient, localRx);
		CompareWalSnapshots(rxClient, localRx);

		// Checking WAL snapshot
		FillData(rxClient, kNsName, 1000);
		{
			auto remoteState = GetNsDataState(localRx, kNsName);
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(remoteState.nsVersion, remoteState.lsn)), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_FALSE(crsn.HasRawData());
			ASSERT_TRUE(crsn.ClusterOperationStat().has_value());
			ASSERT_EQ(crsn.ClusterOperationStat()->leaderId, -1);
			ASSERT_EQ(crsn.ClusterOperationStat()->role, reindexer::ClusterOperationStatus::Role::None);
			for (auto& it : crsn) {
				auto& ch = it.Chunk();
				ASSERT_TRUE(ch.IsWAL());
				ASSERT_FALSE(ch.IsShallow());
				err = localRx.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(kNsName, ch);
				ASSERT_TRUE(err.ok()) << err.what();
			}
		}
		CompareData(rxClient, localRx);
		CompareWalSnapshots(rxClient, localRx);
	}));
	loop.run();
}

TEST_F(SnapshotTestApi, SystemNamespaces) {
	// WAL queries, snapshots and applying of the snapshot chunks are forbidden for the system namespaces, both locally and via RPC: reads
	// would bypass DSN masking of #config, and writes - its checks. Replication does not use these paths, as it skips system namespaces
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		constexpr auto kTimeout = std::chrono::seconds(15);
		reindexer::Reindexer localRx;
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient, localRx);
		InitNS(localRx, kNsName);
		FillData(localRx, kNsName, 0, 10);

		// Prepare valid snapshot chunk from non-system namespace
		Snapshot nsSnapshot;
		auto err = localRx.GetSnapshot(kNsName, SnapshotOpts(), nsSnapshot);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(nsSnapshot.Size(), 0);
		const auto chunk = nsSnapshot.begin().Chunk();

		// Check WAL queries and applying of the snapshot chunks are forbidden for the system namespaces
		const auto checkWalQueries = [](auto& rx) {
			for (const auto& q : {Query(kConfigNamespace).Where("#lsn", CondGt, int64_t(0)),
								  Query(kConfigNamespace).Where("#lsn", CondAny, VariantArray{})}) {
				typename std::decay_t<decltype(rx)>::QueryResultsT qr;
				const auto err = rx.Select(q, qr);
				EXPECT_EQ(err.code(), errForbidden) << q.GetSQL() << ": " << err.what();
			}
		};
		checkWalQueries(localRx);
		checkWalQueries(rxClient);

		Snapshot localSnapshot;
		err = localRx.GetSnapshot(kConfigNamespace, SnapshotOpts(), localSnapshot);
		EXPECT_EQ(err.code(), errForbidden) << err.what();
		client::Snapshot remoteSnapshot;
		err = rxClient.GetSnapshot(kConfigNamespace, SnapshotOpts(), remoteSnapshot);
		EXPECT_EQ(err.code(), errForbidden) << err.what();

		err = localRx.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(kConfigNamespace, chunk);
		EXPECT_EQ(err.code(), errForbidden) << err.what();
		err = rxClient.WithLSN(lsn_t(0, 0)).WithTimeout(kTimeout).ApplySnapshotChunk(kConfigNamespace, chunk);
		EXPECT_EQ(err.code(), errForbidden) << err.what();
	}));
	loop.run();
}

#endif	// REINDEX_WITH_ASAN

TEST_F(SnapshotTestApi, ConcurrentSnapshotsLimit) {
	// Check if concurrent snapshots limit is actually works
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient);

		InitNS(rxClient, kNsName);
		FillData(rxClient, kNsName, 0);

		std::vector<client::Snapshot> snapshots;
		for (size_t i = 0; i < reindexer::net::cproto::kMaxConcurentSnapshots; ++i) {
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			snapshots.emplace_back(std::move(crsn));
		}
		{
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_EQ(err.code(), errLogic) << err.what();
		}
		// Check if snapshot will be freed on server side after iterating over it
		for (auto& it : snapshots.back()) {
			(void)it;
		}
		{
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
			client::Snapshot crsn1;
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_EQ(err.code(), errLogic) << err.what();
		}
		// Check if snapshot will be freed on server side after destructor call
		{
			client::Snapshot crsn;
			auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), crsn);
			ASSERT_TRUE(err.ok()) << err.what();
		}
	}));
	loop.run();
}

TEST_F(SnapshotTestApi, SnapshotInvalidation) {
	// Check if snapshot will be invalidated after reconnect
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient);

		InitNS(rxClient, kNsName);
		FillData(rxClient, kNsName, 0);

		client::Snapshot sn;
		auto err = rxClient.GetSnapshot(kNsName, SnapshotOpts(), sn);
		ASSERT_TRUE(err.ok()) << err.what();

		rxClient.Stop();
		Connect(loop, rxClient);
		err = rxClient.Status(true);
		ASSERT_TRUE(err.ok()) << err.what();

		try {
			for (auto& it : sn) {
				(void)it;
			}
			EXPECT_TRUE(false) << "Exception was expected";
		} catch (Error& e) {
			EXPECT_EQ(e.code(), errNetwork);
			EXPECT_STREQ(e.what(), "Connection was broken and all associated snapshots, queryresults and transaction were invalidated");
		}
	}));
	loop.run();
}

TEST_F(SnapshotTestApi, MaxWALDepth) {
	// Check if max wal depth option for snapshots is actually works
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient);

		InitNS(rxClient, kNsName);
		FillData(rxClient, kNsName, 0);

		constexpr int64_t kValidLimit = 100;
		constexpr int64_t kNegativeLimit = -1;
		constexpr int64_t kTooLargeLimit = 10000;
		client::CoroQueryResults qr(kResultsWithPayloadTypes | kResultsCJson | kResultsWithItemID | kResultsWithRaw);
		ReplicationStateV2 replState;
		auto err = rxClient.GetReplState(kNsName, replState);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(replState.lastLsn.Counter(), kValidLimit);

		{
			// Check valid limit for client snapshot
			client::Snapshot sn;
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kValidLimit), sn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(GetWALItemsCount(sn), kValidLimit + 1);
		}
		{
			// Check negative and large limits for client snapshot
			client::Snapshot sn1, sn2;
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kNegativeLimit), sn1);
			const auto sn1WalItemsCount = GetWALItemsCount(sn1);
			ASSERT_TRUE(err.ok()) << err.what();
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kTooLargeLimit), sn2);
			ASSERT_TRUE(err.ok()) << err.what();
			const auto sn2WalItemsCount = GetWALItemsCount(sn2);
			ASSERT_EQ(sn1WalItemsCount, sn2WalItemsCount);
			ASSERT_EQ(sn1WalItemsCount, replState.lastLsn.Counter() + 1 + 1);
		}
	}));
	loop.run();
}

TEST_F(SnapshotTestApi, MaxWALDepthWithWALOverflow) {
	// Check if max wal depth option for snapshots is works, when WAL ring-buffer is overflowed
	ev::dynamic_loop loop;
	loop.spawn(exceptionWrapper([this, &loop] {
		reindexer::client::CoroReindexer rxClient;
		Connect(loop, rxClient);
		constexpr auto kWALSize = 500;
		constexpr auto kUpsertsCount = 1200;

		InitNS(rxClient, kNsName);
		SetWalSize(rxClient, kWALSize);
		FillData(rxClient, kNsName, 0, kUpsertsCount);

		constexpr int64_t kValidLimit = 100;
		constexpr int64_t kNegativeLimit = -1;
		constexpr int64_t kTooLargeLimit = 10000;
		client::CoroQueryResults qr(kResultsWithPayloadTypes | kResultsCJson | kResultsWithItemID | kResultsWithRaw);
		ReplicationStateV2 replState;
		auto err = rxClient.GetReplState(kNsName, replState);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(replState.lastLsn.Counter(), kValidLimit);
		ASSERT_GT(replState.lastLsn.Counter(), kWALSize);

		{
			// Check valid limit for client snapshot
			client::Snapshot sn;
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kValidLimit), sn);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(GetWALItemsCount(sn), kValidLimit + 1);
		}
		{
			// Check negative and large limits for client snapshot
			client::Snapshot sn1, sn2;
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kNegativeLimit), sn1);
			const auto sn1WalItemsCount = GetWALItemsCount(sn1);
			ASSERT_TRUE(err.ok()) << err.what();
			err = rxClient.GetSnapshot(kNsName, SnapshotOpts(ExtendedLsn(), kTooLargeLimit), sn2);
			ASSERT_TRUE(err.ok()) << err.what();
			const auto sn2WalItemsCount = GetWALItemsCount(sn2);
			ASSERT_EQ(sn1WalItemsCount, sn2WalItemsCount);
			ASSERT_EQ(sn1WalItemsCount, kWALSize + 1);
		}
	}));
	loop.run();
}

}  // namespace reindexer_tests
