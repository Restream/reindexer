#include <future>
#include "auth_tools.h"	 // Make the test DSN comparisons visible before NodeStats deduces noexcept.

#include "async_repl_tools.h"
#include "client/item.h"
#include "client/transaction.h"
#include "cluster/consts.h"
#include "cluster/stats/replicationstats.h"
#include "cluster_operation_api.h"
#include "core/cjson/jsonbuilder.h"
#include "core/query/query.h"
#include "core/system_ns_names.h"
#include "estl/mutex.h"
#include "gtests/tests/gtest_cout.h"
#include "gtests/tools.h"
#include "net/ev/ev.h"
#include "vendor/gason/gason.h"
#include "yaml-cpp/yaml.h"

namespace reindexer_tests {

using namespace reindexer;
using reindexer_tests_tools::exceptionWrapper;

TEST_F(ClusterOperationApi, LeaderElections) {
	// Check leader election on deffirent conditions
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		Cluster cluster(loop, 0, kClusterSize, ports);
		// Await leader and make sure, that it will be elected only once
		auto leaderId = cluster.AwaitLeader(kMaxElectionsTime, true);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Terminating servers..." << std::endl;
		cluster.StopServers(0, kClusterSize);

		TestCout() << "Launch half of the servers..." << std::endl;
		// Launch half of the servers (no consensus)
		for (size_t i = 0; i < kClusterSize / 2; ++i) {
			ASSERT_TRUE(cluster.StartServer(i));
		}
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_EQ(leaderId, -1);

		TestCout() << "Now we should have consensus..." << std::endl;
		// Now we should have consensus
		ASSERT_TRUE(cluster.StartServer(kClusterSize / 2));
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_NE(leaderId, -1);

		TestCout() << "Launch rest of the nodes..." << std::endl;
		// Launch rest of the nodes
		for (size_t i = kClusterSize / 2 + 1; i < kClusterSize; ++i) {
			ASSERT_TRUE(cluster.StartServer(i));
		}
		auto newLeaderId = cluster.AwaitLeader(kMaxElectionsTime, true);
		ASSERT_EQ(leaderId, newLeaderId);

		TestCout() << "Stop nodes without cluster fail..." << std::endl;
		// Stop nodes without cluster fail
		auto safeToRemoveCnt = kClusterSize - (kClusterSize / 2) - 1;
		cluster.StopServers(0, safeToRemoveCnt);
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_NE(leaderId, -1);

		TestCout() << "Remove one more node (cluster should not be able to choose the leader)..." << std::endl;
		// Remove one more node (cluster should not be able to choose the leader)
		ASSERT_TRUE(cluster.StopServer(safeToRemoveCnt));
		loop.sleep(std::chrono::seconds(5));
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, true);
		ASSERT_EQ(leaderId, -1);
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, TransactionTimeout) {
	// Checking correct timeout processing when creating transaction on cluster without consensus
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 3;
		constexpr size_t kNodesCountToStart = 1;
		const std::string_view kNsSome = "some";

		TestCout() << "Starting cluster with one cluster node of " << kClusterSize << "..." << std::endl;
		auto config = Cluster::CreateClusterConfigStatic(0, kClusterSize, ports);
		Cluster cluster(loop, 0, kNodesCountToStart, ports, 0UL, config);
		// Nodes startup is checked during cluster initialization

		TestCout() << "Attempting to create new transaction. Attempt timeout: 1 sec" << std::endl;
		auto start = steady_clock_w::now();
		auto db = cluster.GetNode(0)->api.reindexer->WithTimeout(std::chrono::seconds(1));
		auto tx = db.NewTransaction(kNsSome);
		const auto& err = tx.Status();
		ASSERT_EQ(err.code(), errTimeout) << err;
		auto elapsedSec = std::chrono::duration_cast<std::chrono::seconds>(steady_clock_w::now() - start).count();
		auto thresholdSec = std::chrono::seconds(5).count();
		ASSERT_LE(elapsedSec, thresholdSec);

		TestCout() << "Done" << std::endl;
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, OnlineUpdates) {
	// Check basic online replication in cluster
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		Cluster cluster(loop, 0, kClusterSize, ports);
		int leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);

		const auto kNodeIdWithStats = (leaderId + 1) % kClusterSize;
		cluster.EnablePerfStats(kNodeIdWithStats);

		// Create namespace and fill initial data
		const std::string_view kNsSome = "some";
		constexpr size_t kDataPortion = 100;
		TestCout() << "Init NS" << std::endl;
		cluster.InitNs(leaderId, kNsSome);
		TestCout() << "Fill data" << std::endl;
		cluster.FillData(leaderId, kNsSome, 0, kDataPortion);
		TestCout() << "Wait sync" << std::endl;
		cluster.WaitSync(kNsSome);

		// Stop node, fill more data and await sync
		for (size_t i = 0; i < (kClusterSize) / 2; ++i) {
			TestCout() << "Stopping " << i << std::endl;
			ASSERT_TRUE(cluster.StopServer(i));
			TestCout() << "Await leader" << std::endl;
			leaderId = cluster.AwaitLeader(kMaxElectionsTime);
			ASSERT_NE(leaderId, -1);
			TestCout() << "Fill data" << std::endl;
			cluster.FillData(leaderId, kNsSome, (i + 1) * kDataPortion, kDataPortion / 2);
			cluster.FillDataTx(leaderId, kNsSome, (i + 1) * kDataPortion + kDataPortion / 2, kDataPortion / 2);
			TestCout() << "Wait sync" << std::endl;
			cluster.WaitSync(kNsSome);
		}
		TestCout() << "Done" << std::endl;
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, ForceAndWalSync) {
	// Check full cluster synchronization via all the available mechanisms
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 7;
		Cluster cluster(loop, 0, kClusterSize, ports);
		int leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		const std::string kNsSome = "some";
		constexpr size_t kDataPortion = 100;

		// Fill data for N/2 + 1 nodes
		cluster.StopServers(0, kClusterSize / 2);
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		TestCout() << "Fill data 1" << std::endl;
		cluster.InitNs(leaderId, kNsSome);
		cluster.FillData(leaderId, kNsSome, 0, kDataPortion);

		{
			// Some update request with row-based replication mode
			auto node = cluster.GetNode(leaderId);
			Query q =
				Query(kNsSome).Where(kIdField, CondGe, int(10)).Where(kIdField, CondLe, int(12)).Set(kStringField, randStringAlph(15));
			BaseApi::QueryResultsType qr = node->api.Update(q);
		}

		// Check if the data were replicated after nodes restart
		for (size_t i = 0; i < (kClusterSize) / 2; ++i) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
		}
		TestCout() << "Wait sync 1" << std::endl;
		cluster.WaitSync(kNsSome);

		// Stop half of the nodes again
		cluster.StopServers(kClusterSize / 2 + 1, kClusterSize);

		leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		// Save sync stats
		auto leader = cluster.GetNode(leaderId);
		auto stats = leader->GetReplicationStats(cluster::kClusterReplStatsType);
		const auto forceSyncs = stats.forceSyncs.count;
		const auto walSyncs = stats.walSyncs.count;

		// Fill data and then start node. Repeat until all nodes in the cluster are alive
		TestCout() << "Fill data 2" << std::endl;
		cluster.FillData(leaderId, kNsSome, kDataPortion, kDataPortion);
		bool indexUpdated = false;
		for (size_t i = (kClusterSize) / 2 + 1; i < kClusterSize; ++i) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
			if (!indexUpdated) {
				// Check special case for index update in WAL from issue #2136
				indexUpdated = true;
				auto err = leader->api.reindexer->UpdateIndex(
					kNsSome, IndexDef{std::string(kIdField), {std::string(kIdField)}, "hash", "int", IndexOpts().PK().NoIndexColumn()});
				EXPECT_TRUE(err.ok()) << err.what();
				TestCout() << "Wait sync 2" << std::endl;
				cluster.WaitSync(kNsSome);
			}
			TestCout() << "Fill more" << std::endl;
			cluster.FillData(leaderId, kNsSome, (i + 2) * kDataPortion, kDataPortion / 2);
			cluster.FillDataTx(leaderId, kNsSome, (i + 2) * kDataPortion + kDataPortion / 2, kDataPortion / 2);
		}
		TestCout() << "Wait sync 3" << std::endl;
		cluster.WaitSync(kNsSome);

		// Validate sync stats
		stats = leader->GetReplicationStats(cluster::kClusterReplStatsType);
		EXPECT_EQ(forceSyncs, stats.forceSyncs.count);	// No new force syncs
		EXPECT_LT(walSyncs, stats.walSyncs.count);		// Few new wal syncs
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, TruncateForceAndWalSync) {
	// Check for truncate WAL-replication
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		Cluster cluster(loop, 0, kClusterSize, ports);
		int leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		const std::string kNsSome = "some";
		constexpr size_t kDataPortion = 100;

		// Stopping 1 server to initiate force sync later
		cluster.StopServer(0);
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		TestCout() << "Fill data" << std::endl;
		cluster.InitNs(leaderId, kNsSome);
		cluster.FillData(leaderId, kNsSome, 0, kDataPortion);

		TestCout() << "Wait sync 1" << std::endl;
		cluster.WaitSync(kNsSome);

		// Stopping another server to initiate WAL sync
		cluster.StopServer(1);
		leaderId = cluster.AwaitLeader(kMaxElectionsTime, false);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		TestCout() << "Wait sync 2" << std::endl;
		cluster.WaitSync(kNsSome);

		auto err = cluster.GetNode(leaderId)->api.reindexer->TruncateNamespace(kNsSome);
		ASSERT_TRUE(err.ok());
		TestCout() << "Wait sync on running nodes" << std::endl;
		cluster.WaitSync(kNsSome);
		cluster.StartServer(0);
		cluster.StartServer(1);
		TestCout() << "Wait final sync" << std::endl;
		cluster.WaitSync(kNsSome);
	}));

	loop.run();
}

// clang-format off
#define O_EXPECT_EQ(enable_assertion, val1, val2)    \
	if (enable_assertion) { EXPECT_EQ(val1, val2); } \
	if ((val1) != (val2)) { return false; }

#define O_EXPECT_GT(enable_assertion, val1, val2)    \
	if (enable_assertion) { EXPECT_GT(val1, val2); } \
	if ((val1) <= (val2)) { return false; }

#define O_EXPECT_GE(enable_assertion, val1, val2)    \
	if (enable_assertion) { EXPECT_GE(val1, val2); } \
	if ((val1) < (val2)) { return false; }

#define O_EXPECT_LE(enable_assertion, val1, val2)    \
	if (enable_assertion) { EXPECT_LE(val1, val2); } \
	if ((val1) > (val2)) { return false; }

#define O_EXPECT_TRUE(enable_assertion, val)    \
	if (enable_assertion) { EXPECT_TRUE(val); } \
	if (!(val)) { return false; }
// clang-format on

static bool ValidateStatsOnTestBeginning(size_t kClusterSize, const ClusterOperationApi::Defaults& ports, const std::set<int>& onlineNodes,
										 size_t clusterNssCount, const cluster::ReplicationStats& stats, bool withAssertion) {
	WrSerializer wser;
	stats.GetJSON(wser);

	O_EXPECT_EQ(withAssertion, stats.initialSync.walSyncs.count, 0)
	O_EXPECT_GT(withAssertion, stats.initialSync.totalTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.walSyncs.maxTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.walSyncs.avgTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.count, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.maxTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.avgTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.forceSyncs.count, 0)
	O_EXPECT_EQ(withAssertion, stats.walSyncs.count, 0)
	O_EXPECT_EQ(withAssertion, stats.nodeStats.size(), kClusterSize)

	bool hasUpdates = false;
	for (auto& nodeStat : stats.nodeStats) {
		const DSN kExpectedDsn = MakeDsn(reindexer_server::UserRole::kRoleReplication, nodeStat.serverId,
										 ports.defaultRpcPort + nodeStat.serverId, "node" + std::to_string(nodeStat.serverId));
		O_EXPECT_EQ(withAssertion, nodeStat.dsn, kExpectedDsn)
		if (nodeStat.updatesCount > 0) {
			hasUpdates = true;
			break;
		}
		O_EXPECT_EQ(withAssertion, nodeStat.updatesCount, 0)
		O_EXPECT_TRUE(withAssertion, nodeStat.namespaces.empty())
		if (onlineNodes.count(nodeStat.serverId)) {
			O_EXPECT_EQ(withAssertion, nodeStat.status, cluster::NodeStats::Status::Online)
			O_EXPECT_EQ(withAssertion, nodeStat.syncState, cluster::NodeStats::SyncState::OnlineReplication)
			O_EXPECT_EQ(withAssertion, nodeStat.nssSyncQueue, 0);
		} else {
			O_EXPECT_EQ(withAssertion, nodeStat.status, cluster::NodeStats::Status::Offline)
			O_EXPECT_EQ(withAssertion, nodeStat.syncState, cluster::NodeStats::SyncState::AwaitingResync)
			O_EXPECT_EQ(withAssertion, nodeStat.nssSyncQueue, int64_t(clusterNssCount));
		}
	}
	return !hasUpdates;
}

static bool ValidateStatsOnTestBeginning(size_t kClusterSize, const ClusterOperationApi::Defaults& ports, const std::set<int>& onlineNodes,
										 size_t clusterNssCount, const ServerControl::Interface::Ptr& node) {
	constexpr auto kMaxRetries = 40;
	cluster::ReplicationStats stats;
	for (int i = 0; i < kMaxRetries; ++i) {
		stats = node->GetReplicationStats(cluster::kClusterReplStatsType);
		if (ValidateStatsOnTestBeginning(kClusterSize, ports, onlineNodes, clusterNssCount, stats, false)) {
			break;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(250));
	}

	if (ValidateStatsOnTestBeginning(kClusterSize, ports, onlineNodes, clusterNssCount, stats, true)) {
		return true;
	}
	WrSerializer wser;
	stats.GetJSON(wser);
	TestCout() << "Stats json: " << wser.Slice() << std::endl;
	return false;
}

static bool ValidateStatsOnTestEnding(int leaderId, int kTransitionServer, const std::vector<size_t>& kFirstNodesGroup,
									  const std::vector<size_t>& kSecondNodesGroup, size_t kClusterSize, size_t clusterNssCount,
									  const ClusterOperationApi::Defaults& ports, const cluster::ReplicationStats& stats,
									  bool withAssertion) {
	WrSerializer wser;
	stats.GetJSON(wser);
	O_EXPECT_EQ(withAssertion, stats.initialSync.walSyncs.count, 1)
	O_EXPECT_GT(withAssertion, stats.initialSync.totalTimeUs, 0)
	O_EXPECT_GT(withAssertion, stats.initialSync.walSyncs.maxTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.walSyncs.maxTimeUs, stats.initialSync.walSyncs.avgTimeUs)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.count, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.maxTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.initialSync.forceSyncs.avgTimeUs, 0)
	O_EXPECT_EQ(withAssertion, stats.forceSyncs.count, 0)
	O_EXPECT_EQ(withAssertion, stats.logLevel, LogTrace)
	if (leaderId == kTransitionServer) {
		O_EXPECT_EQ(withAssertion, stats.walSyncs.count, kFirstNodesGroup.size())
	} else {
		O_EXPECT_GE(withAssertion, stats.walSyncs.count, kFirstNodesGroup.size() - 1)
		O_EXPECT_LE(withAssertion, stats.walSyncs.count, kFirstNodesGroup.size())
	}
	O_EXPECT_EQ(withAssertion, stats.nodeStats.size(), kClusterSize) {
		std::set<size_t> onlineNodes, offlineNodes;
		for (auto node : kSecondNodesGroup) {
			offlineNodes.emplace(node);
		}
		for (auto node : kFirstNodesGroup) {
			onlineNodes.emplace(node);
		}
		onlineNodes.emplace(kTransitionServer);
		for (auto& nodeStat : stats.nodeStats) {
			const DSN kExpectedDsn = MakeDsn(reindexer_server::UserRole::kRoleReplication, nodeStat.serverId,
											 ports.defaultRpcPort + nodeStat.serverId, "node" + std::to_string(nodeStat.serverId));
			O_EXPECT_EQ(withAssertion, nodeStat.dsn, kExpectedDsn)
			O_EXPECT_EQ(withAssertion, nodeStat.updatesCount, 0)
			if (onlineNodes.count(nodeStat.serverId)) {
				O_EXPECT_EQ(withAssertion, onlineNodes.count(nodeStat.serverId), 1)
				O_EXPECT_EQ(withAssertion, nodeStat.status, cluster::NodeStats::Status::Online)
				O_EXPECT_EQ(withAssertion, nodeStat.syncState, cluster::NodeStats::SyncState::OnlineReplication)
				O_EXPECT_EQ(withAssertion, nodeStat.isSynchronized, true)
				O_EXPECT_EQ(withAssertion, nodeStat.lastError, Error())
				if (nodeStat.serverId == leaderId) {
					O_EXPECT_EQ(withAssertion, nodeStat.role, cluster::RaftInfo::Role::Leader)
				} else {
					O_EXPECT_EQ(withAssertion, nodeStat.role, cluster::RaftInfo::Role::Follower)
				}
				O_EXPECT_EQ(withAssertion, nodeStat.nssSyncQueue, 0);
				onlineNodes.erase(nodeStat.serverId);
			} else if (offlineNodes.count(nodeStat.serverId)) {
				O_EXPECT_EQ(withAssertion, offlineNodes.count(nodeStat.serverId), 1)
				O_EXPECT_EQ(withAssertion, nodeStat.status, cluster::NodeStats::Status::Offline)
				O_EXPECT_EQ(withAssertion, nodeStat.syncState, cluster::NodeStats::SyncState::AwaitingResync)
				O_EXPECT_EQ(withAssertion, nodeStat.role, cluster::RaftInfo::Role::None)
				O_EXPECT_EQ(withAssertion, nodeStat.isSynchronized, false)
				O_EXPECT_EQ(withAssertion, nodeStat.lastError.code(), errNetwork);
				O_EXPECT_EQ(withAssertion, nodeStat.nssSyncQueue, int64_t(clusterNssCount));
				offlineNodes.erase(nodeStat.serverId);
			} else {
				EXPECT_TRUE(false) << "Unexpected server id: " << nodeStat.serverId << "; json: " << wser.Slice();
				return false;
			}
		}
		O_EXPECT_EQ(withAssertion, onlineNodes.size(), 0)
		O_EXPECT_EQ(withAssertion, offlineNodes.size(), 0)
	}
	return true;
}

template <typename StatsT>
static std::string statsJSON(const StatsT& stats) {
	WrSerializer ser;
	{
		JsonBuilder builder(ser);
		stats.GetJSON(builder);
	}
	return std::string(ser.Slice());
}

template <typename StatsT>
static StatsT parseStats(std::string_view json) {
	StatsT stats{};
	gason::JsonParser parser;
	stats.FromJSON(parser.Parse(json));
	return stats;
}

TEST(NodeStats, AsyncReplicationConfigJSON) {
	// Async replication config of the RAFT cluster's node is serialized and parsed in the documented format: the unknown source is absent,
	// the node without the source has -1. The node's stats keep the object's absence and its last error
	// Above 2^53 a JSON number is no longer exact for every integer: it is an IEEE-754 double with a 53-bit mantissa.
	// The round-trip checks that the full int64 is kept
	constexpr int64_t kSourceId = 10767111600419893;
	const std::pair<cluster::AsyncReplConfigStats, std::string> cases[] = {
		{{}, R"json({"apply_error":{"code":0,"message":""}})json"},
		{{.sourceId = ShardingSourceId::NotSet}, R"json({"source_id":-1,"apply_error":{"code":0,"message":""}})json"},
		{{.sourceId = kSourceId}, fmt::format(R"json({{"source_id":{},"apply_error":{{"code":0,"message":""}}}})json", kSourceId)},
		{{.applyError = Error(errTimeout, "Apply timeout")},
		 fmt::format(R"json({{"apply_error":{{"code":{},"message":"Apply timeout"}}}})json", int(errTimeout))},
	};
	for (const auto& [stats, json] : cases) {
		EXPECT_EQ(statsJSON(stats), json);
		EXPECT_EQ(parseStats<cluster::AsyncReplConfigStats>(json), stats) << json;
	}

	for (const auto& asyncReplConfig :
		 {std::optional<cluster::AsyncReplConfigStats>(), std::optional<cluster::AsyncReplConfigStats>({.sourceId = kSourceId})}) {
		cluster::NodeStats stats{};
		stats.lastError = Error(errNetwork, "Network error");
		stats.asyncReplConfig = asyncReplConfig;
		const auto json = statsJSON(stats);
		const auto parsed = parseStats<cluster::NodeStats>(json);
		EXPECT_EQ(parsed.asyncReplConfig, asyncReplConfig) << json;
		EXPECT_EQ(parsed.lastError, stats.lastError) << json;
	}
}

static cluster::ReplicationStats& nullifyUpdatesStats(cluster::ReplicationStats& stats) {
	stats.pendingUpdatesCount = 0;
	stats.allocatedUpdatesCount = 0;
	stats.allocatedUpdatesSizeBytes = 0;
	for (auto& node : stats.nodeStats) {
		node.updatesCount = 0;
		node.lastError = Error();
	}
	return stats;
}

TEST_F(ClusterOperationApi, InitialLeaderSync) {
	// Check if new leader is able to get newest data from other nodes after elections
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 7;
		const std::vector<size_t> kFirstNodesGroup = {0, 1, 2};	  // Servers to stop after data fill
		const size_t kTransitionServer = 3;						  // The only server, which will have actual data. It belongs to both groups
		const std::vector<size_t> kSecondNodesGroup = {4, 5, 6};  // Empty servers, which have to perfomr sync
		Cluster cluster(loop, 0, kClusterSize, ports);

		const std::string_view kNsSome = "some";
		constexpr size_t kDataPortion = 100;
		constexpr size_t kNssCount = 1;

		// Check force initial sync for nodes from the second group
		cluster.StopServers(kSecondNodesGroup);

		auto leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;
		std::set<int> onlineNodes = {kTransitionServer};
		for (auto id : kFirstNodesGroup) {
			onlineNodes.emplace(id);
		}
		ASSERT_TRUE(ValidateStatsOnTestBeginning(kClusterSize, ports, onlineNodes, 0, cluster.GetNode(leaderId)));

		// Fill data for nodes from the first group
		TestCout() << "Fill data 1" << std::endl;
		cluster.InitNs(leaderId, kNsSome);
		cluster.FillData(leaderId, kNsSome, 0, kDataPortion);
		TestCout() << "Wait sync 1" << std::endl;
		cluster.WaitSync(kNsSome);
		ASSERT_TRUE(ValidateStatsOnTestBeginning(kClusterSize, ports, onlineNodes, kNssCount, cluster.GetNode(leaderId)));

		// Stop cluster
		cluster.StopServers(kFirstNodesGroup);
		TestCout() << "Stopping " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StopServer(kTransitionServer));

		// Start second group. kTransitionServer is the only node with data from previous step
		for (auto i : kSecondNodesGroup) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
		}
		TestCout() << "Starting " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StartServer(kTransitionServer));

		TestCout() << "Wait sync 2" << std::endl;
		cluster.WaitSync(kNsSome);

		// Make sure, that our cluster didn't miss it's data in process
		auto state = cluster.GetNode(kClusterSize - 1)->GetState(kNsSome);
		ASSERT_EQ(state.lsn.Counter(), kDataPortion + 4);

		// Check WAL initial sync for nodes from the first group
		leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		// Fill additional data for second group
		TestCout() << "Fill data 2" << std::endl;
		cluster.FillDataTx(leaderId, kNsSome, 150, kDataPortion);
		cluster.FillData(leaderId, kNsSome, 50, kDataPortion);

		// Stop cluster
		cluster.StopServers(kSecondNodesGroup);
		TestCout() << "Stopping " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StopServer(kTransitionServer));

		// Start first group againt and make sure, that all of the data were replicated from transition node
		for (auto i : kFirstNodesGroup) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
		}
		TestCout() << "Starting " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StartServer(kTransitionServer));

		TestCout() << "Wait sync 3" << std::endl;
		cluster.WaitSync(kNsSome);

		state = cluster.GetNode(0)->GetState(kNsSome);
		ASSERT_EQ(state.lsn.Counter(), 3 * kDataPortion + 4 + 2);  // Data + indexes + tx records

		// Validate stats
		leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;
		cluster::ReplicationStats stats;
		for (unsigned i = 0; i < 40; ++i) {
			stats = cluster.GetNode(leaderId)->GetReplicationStats(cluster::kClusterReplStatsType);
			if (ValidateStatsOnTestEnding(leaderId, kTransitionServer, kFirstNodesGroup, kSecondNodesGroup, kClusterSize, kNssCount, ports,
										  stats, false)) {
				break;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(250));
		}
		WrSerializer serLeader, serFollower;
		stats.GetJSON(serLeader);
		SCOPED_TRACE(fmt::format("Leader's stats: {}", serLeader.Slice()));
		{
			ASSERT_TRUE(ValidateStatsOnTestEnding(leaderId, kTransitionServer, kFirstNodesGroup, kSecondNodesGroup, kClusterSize, kNssCount,
												  ports, stats, true));
		}
		// Validate stats, recieved via followers (this request has to be proxied)
		for (auto nodeId : kFirstNodesGroup) {
			serFollower.Reset();
			auto followerStats = cluster.GetNode(nodeId)->GetReplicationStats(cluster::kClusterReplStatsType);
			followerStats.GetJSON(serFollower);
			SCOPED_TRACE(fmt::format("Follower's stats: {}", serFollower.Slice()));
			EXPECT_EQ(nullifyUpdatesStats(stats), nullifyUpdatesStats(followerStats)) << "Server id: " << nodeId;
		}
	}));

	loop.run();
}

static void OpenEmbeddingNamespace(BaseApi& api, std::string_view nsName) {
	FloatVectorIndexOpts::EmbedderOpts embedder;
	embedder.strategy = FloatVectorIndexOpts::EmbedderOpts::Strategy::EmptyOnly;
	embedder.endpointUrl = "http://127.0.0.1:8000";
	embedder.fields = {"text"};
	FloatVectorIndexOpts::EmbeddingOpts embedding;
	embedding.upsertEmbedder = std::move(embedder);
	auto opts = FloatVectorIndexOpts{}.SetDimension(2).SetEmbedding(std::move(embedding));
	api.OpenNamespace(nsName);
	api.AddIndex(nsName, {"id", "hash", "int", IndexOpts{}.PK()});
	api.AddIndex(nsName, {"text", "hash", "string", IndexOpts{}});
	api.AddIndex(nsName, {"vec", "vec_bf", "float_vector", IndexOpts{}.SetFloatVector(IndexVectorBruteforce, std::move(opts))});
}

TEST_F(ClusterOperationApi, CreateEmbeddingsWildcardOnFollower) {
	// Check that wildcard create_embeddings updates only local namespaces on a RAFT follower.
#if !RX_WITH_BUILTIN_ANN_INDEXES
	GTEST_SKIP() << "Requires the vec_bf index";
#endif
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&] {
		constexpr size_t kClusterSize = 3;
		const std::string kClusterNs = "cluster_embeddings";
		constexpr std::string_view kLocalNs = "local_embeddings";
		Cluster cluster(loop, 0, kClusterSize, ports, {kClusterNs});
		const int leader = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leader, -1);
		const auto leaderNode = cluster.GetNode(leader);
		const auto follower = cluster.GetNode((leader + 1) % kClusterSize);

		// Prepopulated vectors let EmptyOnly skip HTTP requests. The transaction still advances the LSN.
		constexpr std::string_view kItem = R"({"id":1,"text":"test","vec":[1,2]})";
		ASSERT_NO_FATAL_FAILURE(OpenEmbeddingNamespace(leaderNode->api, kClusterNs));
		leaderNode->api.UpsertJSON(kClusterNs, kItem);
		cluster.WaitSync(kClusterNs);
		ASSERT_NO_FATAL_FAILURE(OpenEmbeddingNamespace(follower->api, kLocalNs));
		follower->api.UpsertJSON(kLocalNs, kItem);

		const auto clusterLsn = follower->GetState(kClusterNs).lsn;
		ASSERT_FALSE(clusterLsn.isEmpty());
		for (const auto action : {R"({"type":"action","action":{"command":"create_embeddings","namespace":"*"}})",
								  R"({"type":"action","action":{"command":"create_embeddings"}})"}) {
			SCOPED_TRACE(action);
			const auto localLsn = follower->GetState(kLocalNs).lsn;
			ASSERT_FALSE(localLsn.isEmpty());
			follower->api.UpsertJSON(kConfigNamespace, action);
			EXPECT_GT(follower->GetState(kLocalNs).lsn.Counter(), localLsn.Counter());
			EXPECT_EQ(follower->GetState(kClusterNs).lsn, clusterLsn);
			EXPECT_EQ(leaderNode->GetState(kClusterNs).lsn, clusterLsn);
		}

		const auto err = TryUpsertJSON(follower->api, kConfigNamespace,
									   R"({"type":"action","action":{"command":"create_embeddings","namespace":"cluster_embeddings"}})");
		EXPECT_EQ(err.code(), errWrongReplicationData) << err.what();
	}));
	loop.run();
}

static void RestartAsCandidate(ClusterOperationApi::Cluster& cluster, int nodeId) {
	cluster.StopServers(0, cluster.Size());

	// Start only the outdated node so it cannot win the election yet.
	ASSERT_TRUE(cluster.StartServer(nodeId));
	auto& raftClient = cluster.GetClient(nodeId);
	ASSERT_NO_FATAL_FAILURE(AwaitCondition(
		ClusterOperationApi::kMaxElectionsTime,
		[&] {
			cluster::RaftInfo info;
			return raftClient.GetRaftInfo(info).ok() && info.role == cluster::RaftInfo::Role::Candidate;
		},
		[] { return "The restarted node did not become a candidate"; }));
}

TEST_F(ClusterOperationApi, CreateEmbeddingsDuringInitialLeaderSync) {
	// Check that create_embeddings reads the revision restored by the new leader's initial WAL sync.
#if !RX_WITH_BUILTIN_ANN_INDEXES
	GTEST_SKIP() << "Requires the vec_bf index";
#endif
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&] {
		constexpr size_t kClusterSize = 3;
		const std::string kNs = "embeddings";
		Cluster cluster(loop, 0, kClusterSize, ports, {kNs});
		const int leader = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leader, -1);
		const int outdated = (leader + 1) % kClusterSize;
		const int syncSource = (leader + 2) % kClusterSize;

		// Prepopulate the vectors so the EmptyOnly embedder skips HTTP requests.
		{
			auto& api = cluster.GetNode(leader)->api;
			ASSERT_NO_FATAL_FAILURE(OpenEmbeddingNamespace(api, kNs));
			api.UpsertJSON(kNs, R"({"id":1,"text":"test","vec":[1,2],"revision":1})");
			// This unchanged document preserves the starting LSN for WAL sync after restart.
			api.UpsertJSON(kNs, R"({"id":2,"text":"other","vec":[2,1],"revision":1})");
		}
		cluster.WaitSync(kNs);

		// Let the future leader miss the update to revision 2.
		ASSERT_TRUE(cluster.StopServer(outdated));
		cluster.GetNode(leader)->api.UpsertJSON(kNs, R"({"id":1,"text":"test","vec":[1,2],"revision":2})");
		cluster.WaitSync(kNs);
		ASSERT_NO_FATAL_FAILURE(RestartAsCandidate(cluster, outdated));
		auto candidate = cluster.GetNode(outdated);
		ASSERT_EQ(candidate->api.Select(Query(kNs).Where("id", CondEq, 1).Where("revision", CondEq, 1)).Count(), 1);

		// Submit the action on a separate connection so we can query #config while it waits.
		BaseApi actionApi(
			client::ReindexerConfig{.NetTimeout = kMaxElectionsTime + kMaxSyncTime, .RequestDedicatedThread = true, .ReplToken = {}});
		auto err = actionApi.reindexer->Connect(candidate->kRPCDsn);
		ASSERT_TRUE(err.ok()) << err.what();
		const auto action = fmt::format(R"({{"type":"action","action":{{"command":"create_embeddings","namespace":"{}"}}}})", kNs);
		auto result = std::async(std::launch::async, [&] { return TryUpsertJSON(actionApi, kConfigNamespace, action); });

		// Wait for the server to store the action in #config before restoring quorum.
		const auto query = Query(kConfigNamespace)
							   .Where("type", CondEq, "action")
							   .Where("action.command", CondEq, "create_embeddings")
							   .Where("action.namespace", CondEq, kNs);
		AwaitCondition(
			kMaxElectionsTime, [&] { return candidate->api.Select(query).Count() == 1; },
			[] { return "create_embeddings did not reach #config"; });
		EXPECT_EQ(result.wait_for(std::chrono::seconds(0)), std::future_status::timeout);

		// Elect the outdated node and let it catch up from the replica with revision 2.
		err = cluster.GetClient(outdated).SetDesiredLeaderId(outdated);
		EXPECT_TRUE(err.ok()) << err.what();
		ASSERT_TRUE(cluster.StartServer(syncSource));
		ASSERT_EQ(cluster.AwaitLeader(kMaxElectionsTime), outdated);
		err = result.get();
		ASSERT_TRUE(err.ok()) << err.what();

		// A force sync would replace the namespace and could mask the stale read by restarting the action.
		const auto initialSync = candidate->GetReplicationStats(cluster::kClusterReplStatsType).initialSync;
		EXPECT_GT(initialSync.walSyncs.count, 0);
		EXPECT_EQ(initialSync.forceSyncs.count, 0);

		// Verify on every node that the new leader rewrote revision 2.
		ASSERT_TRUE(cluster.StartServer(leader));
		cluster.WaitSync(kNs);
		const auto updated = Query(kNs).Where("id", CondEq, 1).Where("revision", CondEq, 2);
		for (size_t id = 0; id < kClusterSize; ++id) {
			SCOPED_TRACE(id);
			BaseApi::QueryResultsType results(kResultsWithItemID);
			cluster.GetNode(id)->api.Select(updated, results);
			ASSERT_EQ(results.Count(), 1);
			const auto lsn = results.begin().GetLSN();
			EXPECT_FALSE(lsn.isEmpty());
			EXPECT_EQ(lsn.Server(), outdated);
		}
	}));
	loop.run();
}

TEST_F(ClusterOperationApi, CopyingTxDuringInitialLeaderSync) {
	// Check that a copying transaction waits for the new leader's initial WAL sync and then applies to the restored data.
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&] {
		constexpr size_t kClusterSize = 3;
		constexpr int kLastId = 512;
		const std::string kNs = "copying_tx_sync";
		Cluster cluster(loop, 0, kClusterSize, ports, {kNs});
		const int leader = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leader, -1);
		const int outdated = (leader + 1) % kClusterSize;
		const int syncSource = (leader + 2) % kClusterSize;

		// Create the namespace and keep a common WAL prefix for later catch-up.
		{
			auto& api = cluster.GetNode(leader)->api;
			api.OpenNamespace(kNs);
			api.AddIndex(kNs, {"id", "hash", "int", IndexOpts{}.PK()});
			api.UpsertJSON(kNs, R"({"id":0,"revision":1})");
			// Keep the last common LSN in the WAL when the first document is updated.
			api.UpsertJSON(kNs, R"({"id":1,"revision":1})");
		}
		cluster.WaitSync(kNs);

		// Let the future leader miss the new writes, including the update to revision 2.
		ASSERT_TRUE(cluster.StopServer(outdated));
		{
			// Apply the missed writes with plain upserts, and leave revision 2 last so the client transaction matches it only after WAL
			// sync.
			auto& api = cluster.GetNode(leader)->api;
			for (int id = 2; id <= kLastId; ++id) {
				api.UpsertJSON(kNs, fmt::format(R"({{"id":{},"revision":1}})", id));
			}
			api.UpsertJSON(kNs, R"({"id":0,"revision":2})");
		}
		cluster.WaitSync(kNs);

		ASSERT_NO_FATAL_FAILURE(RestartAsCandidate(cluster, outdated));
		const auto candidate = cluster.GetNode(outdated);

		// Enable copying and confirm the candidate still has the stale revision.
		ASSERT_NO_FATAL_FAILURE(candidate->SetTxAlwaysCopySize(1, kNs));
		cluster.EnablePerfStats(outdated);
		const auto stale = Query(kNs).Where("id", CondEq, 0).Where("revision", CondEq, 1);
		ASSERT_EQ(candidate->api.Select(stale).Count(), 1);

		// Queue the copying transaction before restoring quorum so commit races the initial WAL sync.
		BaseApi writer(
			client::ReindexerConfig{.NetTimeout = kMaxElectionsTime + kMaxSyncTime, .RequestDedicatedThread = true, .ReplToken = {}});
		auto err = writer.reindexer->Connect(candidate->kRPCDsn);
		ASSERT_TRUE(err.ok()) << err.what();
		auto committed = std::async(std::launch::async, [&]() -> size_t {
			auto tx = writer.NewTransaction(kNs);
			if (!tx.Status().ok()) {
				return 0;
			}
			const auto status = tx.Modify(Query(kNs).Where("id", CondEq, 0).Where("revision", CondEq, 2).Set("revision", 3));
			EXPECT_TRUE(status.ok()) << status.what();
			return status.ok() ? writer.CommitTransaction(tx).Count() : 0;
		});

		// Elect the outdated node and wait until the transaction commits on the restored revision.
		err = cluster.GetClient(outdated).SetDesiredLeaderId(outdated);
		EXPECT_TRUE(err.ok()) << err.what();
		ASSERT_TRUE(cluster.StartServer(syncSource));
		ASSERT_EQ(cluster.AwaitLeader(kMaxElectionsTime), outdated);
		ASSERT_EQ(committed.get(), 1) << "The transaction must update the revision restored from the WAL";

		// WAL sync must restore the missed records; a force sync could hide a stale copy.
		const auto initialSync = candidate->GetReplicationStats(cluster::kClusterReplStatsType).initialSync;
		EXPECT_GT(initialSync.walSyncs.count, 0);
		EXPECT_EQ(initialSync.forceSyncs.count, 0);
		const auto copied = Query(kPerfStatsNamespace).Where("name", CondEq, kNs).Where("transactions.total_copy_count", CondEq, 1);
		EXPECT_EQ(candidate->api.Select(copied).Count(), 1);

		// Verify on every node that the missed records survived and revision 3 was applied.
		ASSERT_TRUE(cluster.StartServer(leader));
		cluster.WaitSync(kNs);
		const auto updated = Query(kNs).Where("id", CondEq, 0).Where("revision", CondEq, 3);
		const auto preserved = Query(kNs).Where("id", CondGe, 1).Where("id", CondLe, kLastId).Where("revision", CondEq, 1);
		for (size_t id = 0; id < kClusterSize; ++id) {
			SCOPED_TRACE(id);
			auto& api = cluster.GetNode(id)->api;
			EXPECT_EQ(api.Select(updated).Count(), 1);
			EXPECT_EQ(api.Select(preserved).Count(), kLastId);
		}
	}));
	loop.run();
}

TEST_F(ClusterOperationApi, ReelectLaggingLeaderUnderLoad) {
	// Check that re-electing a lagging leader preserves all writes acknowledged while it was a follower.
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&] {
		constexpr int kClusterSize = 3;
		constexpr std::string_view kNs = "reelection";
		constexpr int kInitialRows = 3000;
		constexpr int kRounds = 3;
		constexpr int kTransactions = 64;
		Cluster cluster(loop, 0, kClusterSize, ports);
		const int a = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(a, -1);
		const int b = (a + 1) % kClusterSize;
		const int c = (a + 2) % kClusterSize;

		// Seed all replicas, then slow down transaction replay on A by copying the namespace for every transaction.
		cluster.InitNs(a, kNs);
		cluster.FillDataTx(a, kNs, 0, kInitialRows);
		cluster.WaitSync(kNs);
		cluster.GetNode(a)->SetTxAlwaysCopySize(1, kNs);

		auto checkConfirmed = [&](int lastId) {
			cluster.WaitSync(kNs);
			// All writes succeeded and id is an integer primary key, so every ID in this range must be present.
			const auto query = Query(kNs).Where(kIdField, CondRange, {0, lastId});
			for (size_t node = 0; node < cluster.Size(); ++node) {
				SCOPED_TRACE(node);
				ASSERT_EQ(cluster.GetNode(node)->api.Select(query).Count(), size_t(lastId + 1));
			}
		};

		int nextId = kInitialRows;
		int lagging = 0;
		for (int round = 0; round < kRounds; ++round) {
			SCOPED_TRACE(round);

			// Switch to B and use small transactions to make A fall behind.
			int leader = a;
			ASSERT_NO_FATAL_FAILURE(cluster.ChangeLeader(leader, b));
			for (int i = 0; i < kTransactions; ++i) {
				ASSERT_NO_FATAL_FAILURE(cluster.FillDataTx(b, kNs, nextId++, 1));
			}

			// Write the marker through C so both B (leader) and C (emitter) must apply it before acknowledging it.
			const int marker = nextId++;
			ASSERT_NO_FATAL_FAILURE(cluster.AddRow(c, kNs, marker));
			const auto query = Query(kNs).Where(kIdField, CondEq, marker);
			auto checkQuorum = [&] {
				for (int node : {b, c}) {
					SCOPED_TRACE(node);
					client::QueryResults qr;
					ASSERT_NO_FATAL_FAILURE(cluster.GetNode(node)->api.Select(query, qr));
					ASSERT_EQ(qr.Count(), 1) << "Missing confirmed id " << marker;
				}
			};
			ASSERT_NO_FATAL_FAILURE(checkQuorum());

			// Re-elect A immediately. The marker must stay on B and C until A catches up.
			ASSERT_NO_FATAL_FAILURE(cluster.GetNode(b)->SetClusterLeader(a));
			const auto deadline = std::chrono::steady_clock::now() + kMaxElectionsTime + kMaxSyncTime;
			bool behind = false;
			for (;;) {
				ASSERT_NO_FATAL_FAILURE(checkQuorum());
				cluster::RaftInfo info;
				const auto err = cluster.GetClient(a).GetRaftInfo(info);
				ASSERT_TRUE(err.ok()) << err.what();
				if (info.role == cluster::RaftInfo::Role::Leader) {
					client::QueryResults local;
					ASSERT_NO_FATAL_FAILURE(cluster.GetNode(a)->api.Select(query, local));
					if (local.Count() == 1) {
						break;
					}
					behind = true;
				}
				ASSERT_LT(std::chrono::steady_clock::now(), deadline);
				loop.sleep(std::chrono::milliseconds(1));
			}
			lagging += behind;
			ASSERT_NO_FATAL_FAILURE(checkConfirmed(marker));
		}
		TestCout() << "A was missing the confirmed marker after " << lagging << " of " << kRounds << " re-elections" << std::endl;

		// Verify that every node has both the new write on A and all earlier writes.
		ASSERT_NO_FATAL_FAILURE(cluster.AddRow(a, kNs, nextId));
		checkConfirmed(nextId);
	}));
	loop.run();
}

TEST_F(ClusterOperationApi, EarlyWriteDuringInitialLeaderSync) {
	// Check that a write to a ready namespace survives a change of sync source during initial leader sync.
	net::ev::dynamic_loop loop;
	const auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&] {
		constexpr int kClusterSize = 3;
		constexpr std::string_view kReady = "ready";
		constexpr std::string_view kBehind = "behind";
		constexpr int kRows = 4000;
		Cluster cluster(loop, 0, kClusterSize, ports);
		const int source = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(source, -1);
		const int candidate = (source + 1) % kClusterSize;
		const int other = (source + 2) % kClusterSize;

		// Start with both namespaces in sync on all three nodes.
		for (auto ns : {kReady, kBehind}) {
			cluster.InitNs(source, ns);
			cluster.AddRow(source, ns, 0);
			cluster.WaitSync(ns);
		}

		// Let the future leader miss enough writes to 'behind' to require a full snapshot. Leave 'ready' up to date.
		ASSERT_TRUE(cluster.StopServer(candidate));
		for (int id : {source, other}) {
			cluster.GetNode(id)->SetWALSize(100, kBehind);
		}
		cluster.FillDataTx(source, kBehind, 1, kRows);
		cluster.WaitSync(kBehind);
		const auto latest = cluster.GetNode(source)->GetState(kBehind);
		ASSERT_NO_FATAL_FAILURE(RestartAsCandidate(cluster, candidate));
		const auto node = cluster.GetNode(candidate);
		auto& raft = cluster.GetClient(candidate);

		// Submit the write on a separate connection so we can read from the new leader while the client waits.
		BaseApi writer(
			client::ReindexerConfig{.NetTimeout = kMaxElectionsTime + kMaxSyncTime, .RequestDedicatedThread = true, .ReplToken = {}});
		auto err = writer.reindexer->Connect(node->kRPCDsn);
		ASSERT_TRUE(err.ok()) << err.what();
		err = raft.SetDesiredLeaderId(candidate);
		ASSERT_TRUE(err.ok()) << err.what();
		auto write = std::async(std::launch::async, [&] { return TryUpsertJSON(writer, kReady, R"({"id":1})"); });
		ASSERT_TRUE(cluster.StartServer(source));

		// The write must be visible locally while 'behind' is still stale and the client is waiting for acknowledgement.
		const auto early = Query(kReady).Where(kIdField, CondEq, 1);
		const auto deadline = std::chrono::steady_clock::now() + kMaxElectionsTime;
		while (node->api.Select(early).Count() == 0) {
			ASSERT_LT(std::chrono::steady_clock::now(), deadline);
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		cluster::RaftInfo info;
		err = raft.GetRaftInfo(info);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_EQ(info.role, cluster::RaftInfo::Role::Leader);
		EXPECT_EQ(write.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
		const auto lastRow = Query(kBehind).Where(kIdField, CondEq, kRows);
		ASSERT_EQ(node->api.Select(lastRow).Count(), 0);

		// Bring up the other replica first to keep quorum when we stop the original sync source.
		ASSERT_TRUE(cluster.StartServer(other));
		ASSERT_TRUE(cluster.StopServer(source));
		err = write.get();
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_EQ(node->api.Select(lastRow).Count(), 1);
		ASSERT_EQ(cluster.AwaitLeader(kMaxElectionsTime), candidate);

		// Verify the early write and the restored snapshot on all three nodes.
		ASSERT_TRUE(cluster.StartServer(source));
		cluster.WaitSync(kReady);
		cluster.WaitSync(kBehind, latest.lsn);
		for (size_t id = 0; id < cluster.Size(); ++id) {
			SCOPED_TRACE(id);
			const auto replica = cluster.GetNode(id);
			EXPECT_EQ(replica->api.Select(early).Count(), 1);
			EXPECT_EQ(replica->api.Select(Query(kBehind)).Count(), kRows + 1);
			EXPECT_EQ(replica->GetState(kBehind).checksum, latest.checksum);
		}
	}));
	loop.run();
}

TEST_F(ClusterOperationApi, InitialLeaderSyncWithConcurrentSnapshots) {
	// Check if new leader is able to get newest data from other nodes after elections and handle max snapshots limit correctly
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		const std::vector<size_t> kFirstNodesGroup = {0, 1};   // Servers to stop after data fill
		const size_t kTransitionServer = 2;					   // The only server, which will have actual data. It belongs to both groups
		const std::vector<size_t> kSecondNodesGroup = {3, 4};  // Empty servers, which have to perfomr sync
		Cluster cluster(loop, 0, kClusterSize, ports, std::vector<std::string>(), std::chrono::milliseconds(3000), -1, 1);

		const std::vector<std::string> kNsNames = {"ns1", "ns2", "ns3", "ns4", "ns5", "ns6", "ns7", "ns8", "ns9", "ns10"};
		constexpr size_t kDataPortion = 20;

		// Check force initial sync for nodes from the second group
		cluster.StopServers(kSecondNodesGroup);

		auto leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		// Fill data for nodes from the first group
		TestCout() << "Fill data 1" << std::endl;
		for (auto& ns : kNsNames) {
			cluster.InitNs(leaderId, ns);
			cluster.FillData(leaderId, ns, 0, kDataPortion);
		}
		TestCout() << "Wait sync 1" << std::endl;
		for (auto& ns : kNsNames) {
			cluster.WaitSync(ns);
		}

		// Stop cluster
		cluster.StopServers(kFirstNodesGroup);
		TestCout() << "Stopping " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StopServer(kTransitionServer));

		// Start second group. kTransitionServer is the only node with data from previous step
		for (auto i : kSecondNodesGroup) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
		}
		TestCout() << "Starting " << kTransitionServer << std::endl;
		ASSERT_TRUE(cluster.StartServer(kTransitionServer));

#ifdef RX_LONG_REPLICATION_TIMEOUT
		// On Github CI OSX runners ns renames are really slow sometimes
		const std::chrono::seconds syncTime = std::chrono::seconds(45);
#else
		const std::chrono::seconds syncTime = kMaxSyncTime;
#endif

		TestCout() << "Wait sync 2" << std::endl;
		for (auto& ns : kNsNames) {
			cluster.WaitSync(ns, lsn_t(), lsn_t(), syncTime);
		}

		// Make sure, that our cluster didn't miss it's data in process
		for (auto& ns : kNsNames) {
			auto state = cluster.GetNode(kClusterSize - 1)->GetState(ns);
			ASSERT_EQ(state.lsn.Counter(), kDataPortion + 4);
		}
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, MultithreadSyncTest) {
	// Check full cluster synchronization via all the available mechanisms
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		Cluster cluster(loop, 0, kClusterSize, ports, std::vector<std::string>(), std::chrono::milliseconds(200));

		const std::vector<std::string> kNsNames = {"ns1", "ns2", "ns3"};
		std::vector<std::thread> threads;
		constexpr size_t kDataPortion = 100;
		constexpr size_t kMaxDataId = 10000;
		std::atomic<bool> terminate = {false};

		int leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		auto dataFillF = ([&cluster, &terminate, leaderId](const std::string& ns) {
			while (!terminate) {
				constexpr size_t kDataPart = kDataPortion / 10;
				for (size_t i = 0; i < 10; ++i) {
					auto idx = rand() % kMaxDataId;
					cluster.FillData(leaderId, ns, idx, kDataPart);
					std::this_thread::sleep_for(std::chrono::milliseconds(20));
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
			}
		});
		auto txF = ([&cluster, &terminate, leaderId](const std::string& ns) {
			try {
				while (!terminate) {
					auto node = cluster.GetNode(leaderId);
					auto tx = node->api.reindexer->NewTransaction(ns);
					ASSERT_TRUE(tx.Status().ok()) << tx.Status().what();

					constexpr size_t kDataPart = kDataPortion / 5;
					for (size_t i = 0; i < kDataPart; ++i) {
						auto idx = rand() % kMaxDataId;
						auto item = tx.NewItem();
						cluster.FillItem(node->api, item, idx);
						auto err = tx.Upsert(std::move(item));
						ASSERT_TRUE(err.ok()) << err.what();
					}
					for (size_t i = 0; i < 2; ++i) {
						int minIdx = rand() % kMaxDataId;
						int maxIdx = minIdx + 100;
						Query q =
							Query(ns).Where(kIdField, CondGe, minIdx).Where(kIdField, CondLe, maxIdx).Set(kStringField, randStringAlph(25));
						auto err = tx.Modify(std::move(q));
						ASSERT_TRUE(err.ok()) << err.what();
					}
					for (size_t i = 0; i < 2; ++i) {
						int minIdx = rand() % kMaxDataId;
						int maxIdx = minIdx + 100;
						Query q = Query(ns).Delete().Where(kIdField, CondGe, minIdx).Where(kIdField, CondLe, maxIdx);
						auto err = tx.Modify(std::move(q));
						ASSERT_TRUE(err.ok()) << err.what();
					}
					BaseApi::QueryResultsType qrTx;
					auto err = node->api.reindexer->CommitTransaction(tx, qrTx);
					ASSERT_TRUE(err.ok()) << err.what();

					std::this_thread::sleep_for(std::chrono::milliseconds(50));
				}
			} catch (Error& e) {
				ASSERT_TRUE(false) << e.what();
			}
		});
		auto selectF = ([&cluster, &terminate, leaderId](const std::string& ns) {
			unsigned counter = 0;
			while (!terminate) {
				if (counter++ % 2 == 0) {
					// FT request, which must be valid
					auto node = cluster.GetNode(leaderId);
					Query q = Query(ns).Where(kFTField, CondEq, "text");
					BaseApi::QueryResultsType qr = node->api.Select(q);
				} else {
					// Select from random node (node may be offline)
					auto id = rand() % kClusterSize;
					auto node = cluster.GetNode(id);
					if (node) {
						BaseApi::QueryResultsType qr;
						// errors are acceptable here; ignore
						std::ignore = node->api.SelectErr(Query(ns), qr);
					}
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(30));
			}
		});
		auto updateF = ([&cluster, &terminate, leaderId](const std::string& ns) {
			std::vector<std::string> newFields;
			while (!terminate) {
				int minIdx = rand() % kMaxDataId;
				int maxIdx = minIdx + 300;
				{
					auto node = cluster.GetNode(leaderId);
					Query q =
						Query(ns).Where(kIdField, CondGe, minIdx).Where(kIdField, CondLe, maxIdx).Set(kStringField, randStringAlph(15));
					node->api.Update(q);
				}
				if (newFields.size() >= 20) {
					auto node = cluster.GetNode(leaderId);
					Query q = Query(ns);
					for (size_t i = 0; i < newFields.size(); ++i) {
						q.Drop(newFields[i]);
					}
					node->api.Update(q);
					newFields.clear();
				}
				{
					newFields.emplace_back(randStringAlph(20));
					auto node = cluster.GetNode(leaderId);
					Query q =
						Query(ns).Where(kIdField, CondGe, minIdx).Where(kIdField, CondLe, maxIdx).Set(newFields.back(), randStringAlph(15));
					node->api.Update(q);
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
			}
		});
		auto deleteF = ([&cluster, &terminate, leaderId](const std::string& ns) {
			while (!terminate) {
				int minIdx = rand() % kMaxDataId;
				int maxIdx = minIdx + 200;
				auto node = cluster.GetNode(leaderId);
				Query q = Query(ns).Where(kIdField, CondGe, minIdx).Where(kIdField, CondLe, maxIdx);
				node->api.Delete(q);
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
			}
		});

		// Create few different thread for each namespace
		for (auto& ns : kNsNames) {
			cluster.InitNs(leaderId, ns);

			threads.emplace_back(dataFillF, std::ref(ns));
			threads.emplace_back(dataFillF, std::ref(ns));
			threads.emplace_back(txF, std::ref(ns));
			threads.emplace_back(updateF, std::ref(ns));
			threads.emplace_back(deleteF, std::ref(ns));
			threads.emplace_back(selectF, std::ref(ns));
		}

		// Restart followers
		std::vector<size_t> stopped;
		{
			int i = 0;
			while (stopped.size() < kClusterSize / 2) {
				if (i != leaderId) {
					std::this_thread::sleep_for(std::chrono::milliseconds(1500));
					ASSERT_TRUE(cluster.StopServer(i));
					stopped.emplace_back(i);
				}
				++i;
			}
		}
		for (auto i : stopped) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1500));
			ASSERT_TRUE(cluster.StartServer(i));
		}

		terminate = true;
		for (auto& th : threads) {
			th.join();
		}

		// Make shure, that cluster is synchronized
		for (auto& ns : kNsNames) {
			TestCout() << "Wait sync for " << ns << std::endl;
			cluster.WaitSync(ns);
		}
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, NamespaceOperationsOnlineReplication) {
	// Check if Add/Rename/Drop namespace are replicating correctly in concurrent environment
	constexpr size_t kClusterSize = 5;
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		Cluster cluster(loop, 0, kClusterSize, ports);

		const std::string kBaseNsName = "ns_name";
		std::vector<std::thread> threads;
		constexpr size_t kBaseDataPortion = 10;

		int leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;

		std::vector<NamespaceData> existingNamespaces;
		reindexer::mutex mtx;
		auto nsOperationsSequenceF = ([&cluster, leaderId, &existingNamespaces, &mtx, &kBaseNsName](size_t tid) {
			size_t id = 1;
			{
				// Add and fill namespace
				const std::string kNsName = kBaseNsName + "_" + std::to_string(tid) + "_" + std::to_string(id);
				cluster.InitNs(leaderId, kNsName);
				const auto dataCount = kBaseDataPortion * (1 + tid) + id;
				cluster.FillData(leaderId, kNsName, 0, dataCount);
				const auto state = cluster.GetNode(leaderId)->GetState(kNsName);
				ASSERT_EQ(state.nsVersion.Server(), leaderId);
				lock_guard lck(mtx);
				existingNamespaces.emplace_back(NamespaceData{kNsName, lsn_t(dataCount + 4, leaderId), state.nsVersion});
			}
			++id;
			{
				// Add, fill and drop namespace
				const std::string kNsName = kBaseNsName + "_" + std::to_string(tid) + "_" + std::to_string(id);
				cluster.InitNs(leaderId, kNsName);
				const auto dataCount = kBaseDataPortion * (1 + tid) + id;
				cluster.FillData(leaderId, kNsName, 0, dataCount);
				auto err = cluster.GetNode(leaderId)->api.reindexer->DropNamespace(kNsName);
				ASSERT_TRUE(err.ok()) << err.what();
			}
			++id;
			{
				// Add, fill, drop and add again
				const std::string kNsName = kBaseNsName + "_" + std::to_string(tid) + "_" + std::to_string(id);
				cluster.InitNs(leaderId, kNsName);
				const auto dataCount = kBaseDataPortion * (1 + tid) + id;
				cluster.FillData(leaderId, kNsName, 0, dataCount);
				auto err = cluster.GetNode(leaderId)->api.reindexer->DropNamespace(kNsName);
				ASSERT_TRUE(err.ok()) << err.what();
				cluster.InitNs(leaderId, kNsName);
				cluster.FillData(leaderId, kNsName, 0, dataCount);
				const auto state = cluster.GetNode(leaderId)->GetState(kNsName);
				ASSERT_EQ(state.nsVersion.Server(), leaderId);
				lock_guard lck(mtx);
				existingNamespaces.emplace_back(NamespaceData{kNsName, lsn_t(dataCount + 4, leaderId), state.nsVersion});
			}
		});

		threads.emplace_back(nsOperationsSequenceF, 0);
		threads.emplace_back(nsOperationsSequenceF, 1);
		threads.emplace_back(nsOperationsSequenceF, 2);

		for (auto& th : threads) {
			th.join();
		}

		// Make shure, that cluster is synchronized
		cluster.ValidateNamespaceList(existingNamespaces);
	}));

	loop.run();
}

TEST_F(ClusterOperationApi, NamespaceVersioning) {
	// Check if new leader will get the latest namespace version if multiple versions are available
	net::ev::dynamic_loop loop;
	auto ports = GetDefaults();
	loop.spawn(exceptionWrapper([&loop, &ports] {
		constexpr size_t kClusterSize = 5;
		Cluster cluster(loop, 0, kClusterSize, ports);

		const std::string_view kNsName = "some";
		constexpr size_t kDataPortion1 = 30;
		constexpr size_t kDataPortion2 = 20;
		constexpr size_t kDataPortion3 = 10;

		auto leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Leader id is " << leaderId << std::endl;
		size_t id = 0;

		ReplicationTestState latestNsState;
		auto CreateAndDropNsFn = [&leaderId, &cluster, kNsName, &latestNsState](size_t dataCount, size_t stopId, bool drop,
																				bool awaitLeader) {
			// Create ns and fill data
			TestCout() << "Fill data" << std::endl;
			cluster.InitNs(leaderId, kNsName);
			cluster.FillData(leaderId, kNsName, 0, dataCount);
			TestCout() << "Wait sync" << std::endl;
			cluster.WaitSync(kNsName);
			latestNsState = cluster.GetNode(leaderId)->GetState(kNsName);
			// Stop one of the nodes
			TestCout() << "Stopping " << stopId << std::endl;
			EXPECT_TRUE(cluster.StopServer(stopId));
			if (awaitLeader) {
				leaderId = cluster.AwaitLeader(kMaxElectionsTime);
				EXPECT_NE(leaderId, -1);
				TestCout() << "Leader id is " << leaderId << std::endl;
			}
			if (drop) {
				cluster.DropNs(leaderId, kNsName);
			}
		};

		// Stop one of the nodes with ns version 1
		CreateAndDropNsFn(kDataPortion1, id++, true, true);
		// Stop one of the nodes with ns version 2
		CreateAndDropNsFn(kDataPortion2, id++, true, true);
		// Stop one of the nodes with ns version 3 and get latest ns state
		CreateAndDropNsFn(kDataPortion3, id++, false, false);
		const auto kLastRestartId = id + 1;
		for (size_t i = id; i < kClusterSize; ++i) {
			TestCout() << "Stopping " << i << std::endl;
			ASSERT_TRUE(cluster.StopServer(i));
		}

		for (size_t i = 0; i < kLastRestartId; ++i) {
			TestCout() << "Starting " << i << std::endl;
			ASSERT_TRUE(cluster.StartServer(i));
		}
		leaderId = cluster.AwaitLeader(kMaxElectionsTime);
		ASSERT_NE(leaderId, -1);
		TestCout() << "Wait final sync" << std::endl;
		cluster.WaitSync(kNsName);
		const auto state = cluster.GetNode(leaderId)->GetState(kNsName);
		ASSERT_EQ(latestNsState.lsn, state.lsn);
		ASSERT_EQ(latestNsState.nsVersion, state.nsVersion);
		ASSERT_EQ(latestNsState.checksum, state.checksum);
		ASSERT_EQ(latestNsState.dataCount, state.dataCount);
	}));

	loop.run();
}

}  // namespace reindexer_tests
