#include <algorithm>
#include <thread>
#include "auth_tools.h"
#include "cascade_replication_api.h"
#include "client/coroqueryresults.h"
#include "client/cororeindexer.h"
#include "client/corotransaction.h"
#include "client/item.h"
#include "client/transaction.h"
#include "cluster/config.h"
#include "cluster/consts.h"
#include "cluster/stats/replicationstats.h"
#include "core/system_ns_names.h"
#include "gtests/tests/gtest_cout.h"
#include "net/ev/ev.h"
#include "quantization_helpers.h"
#include "tools/fsops.h"
#include "vendor/gason/gason.h"

namespace reindexer_tests {

using namespace reindexer;

TEST_F(CascadeReplicationApi, MasterSlaveSyncByWalAddRow) {
	// Check WAL synchronization on a single row
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "MasterSlaveSyncByWalAddRow"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");

	std::vector<int> clusterConfig = {-1, 0};
	Cluster cluster = CreateConfiguration(clusterConfig, 10, kDbPathMaster);
	UpdateReplTokensByConfiguration(cluster, clusterConfig);

	TestNamespace1 ns1(cluster.Get(0));
	cluster.Get(0)->SetWALSize(100000, ns1.nsName_);
	int n1 = 1000;
	ns1.AddRows(cluster.Get(0), 0, n1);

	WaitSync(cluster.Get(0), cluster.Get(1), ns1.nsName_);

	const auto replState = cluster.Get(1)->GetState(ns1.nsName_);
	ASSERT_EQ(replState.role, ClusterOperationStatus::Role::SimpleReplica);

	cluster.ShutdownServer(1);

	const int startId = 10000;
	const unsigned int n2 = 2000;
	auto master = cluster.Get(0);
	auto ThreadAdd = [&master, &ns1]() {
		master->SetWALSize(50000, ns1.nsName_);
		ns1.AddRows(master, startId, n2);
	};

	std::thread insertThread(ThreadAdd);

	std::this_thread::sleep_for(std::chrono::milliseconds(10));

	cluster.InitServer(1, kDbPathMaster + std::to_string(1), "db", true);

	insertThread.join();

	WaitSync(cluster.Get(0), cluster.Get(1), "ns1");

	std::vector<int> ids0;
	ns1.GetData(cluster.Get(0), ids0);
	std::vector<int> ids1;
	ns1.GetData(cluster.Get(1), ids1);

	EXPECT_TRUE(ids1.size() == (n1 + n2));
	EXPECT_TRUE(ids0 == ids1);
}

TEST_F(CascadeReplicationApi, MasterSlaveStart) {
	// Check WAL/force sync on multiple rows
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "MasterSlaveStart"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");

	std::vector<int> clusterConfig = {-1, 0};
	auto cluster = CreateConfiguration(clusterConfig, 10, kDbPathMaster);
	UpdateReplTokensByConfiguration(cluster, clusterConfig);

	// Insert 100 rows
	std::string nsName("ns1");
	TestNamespace1 ns1(cluster.Get(0), nsName);

	unsigned int n1 = 100;
	ns1.AddRows(cluster.Get(0), 0, n1);
	cluster.Get(0)->SetWALSize(1000, "ns1");

	WaitSync(cluster.Get(0), cluster.Get(1), nsName);
	// restart Slave
	cluster.RestartServer(1, kDbPathMaster);
	WaitSync(cluster.Get(0), cluster.Get(1), nsName);

	// shutdown slave
	cluster.ShutdownServer(1);
	// insert another 100 rows (200 total)
	ns1.AddRows(cluster.Get(0), n1 + 1, n1);

	// run slave
	cluster.InitServer(1, kDbPathMaster + std::to_string(1), "db", true);
	WaitSync(cluster.Get(0), cluster.Get(1), nsName);

	std::vector<int> ids0;
	ns1.GetData(cluster.Get(0), ids0);
	std::vector<int> ids1;
	ns1.GetData(cluster.Get(1), ids1);

	EXPECT_TRUE(ids1.size() == (n1 + n1));
	EXPECT_TRUE(ids0 == ids1);
}

TEST_F(CascadeReplicationApi, InterceptingSeparateSlaveNsLists) {
	// Check replication with intercepting separate nodes namespace lists
	/*
				 leader
			 /      |    \
			1       2    3
		(ns1,ns2) (ns1) (*-ns1,ns2,ns3)
	*/
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "InterceptingSeparateSlaveNsLists"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");
	const std::string kNs1 = "ns1";
	const std::string kNs2 = "ns2";
	const std::string kNs3 = "ns3";
	const std::vector<std::string> kFollowerNsList1 = {kNs1, kNs2};
	const std::vector<std::string> kFollowerNsList2 = {kNs1};
	const std::vector<std::string> kFollowerNsList3 = {};

	std::vector<FollowerConfig> clusterConfig = {FollowerConfig{-1}, FollowerConfig{0, kFollowerNsList1},
												 FollowerConfig{0, kFollowerNsList2}, FollowerConfig{0}};
	auto cluster = CreateConfiguration(clusterConfig, 10, kDbPathMaster, {});

	// Insert few rows to each namespace
	auto leader = cluster.Get(0);
	std::vector<TestNamespace1> testNss = {TestNamespace1{leader, kNs1}, TestNamespace1{leader, kNs2}, TestNamespace1{leader, kNs3}};
	const unsigned int n1 = 20;
	for (auto& ns : testNss) {
		ns.AddRows(leader, 0, n1);
	}

	WaitSync(leader, cluster.Get(1), kNs1);
	WaitSync(leader, cluster.Get(1), kNs2);
	WaitSync(leader, cluster.Get(2), kNs1);
	WaitSync(leader, cluster.Get(3), kNs1);
	WaitSync(leader, cluster.Get(3), kNs2);
	WaitSync(leader, cluster.Get(3), kNs3);
	ValidateNsList(cluster.Get(1), clusterConfig[1].nsList.value());  // NOLINT(bugprone-unchecked-optional-access)
	ValidateNsList(cluster.Get(2), clusterConfig[2].nsList.value());  // NOLINT(bugprone-unchecked-optional-access)
	ValidateNsList(cluster.Get(3), {kNs1, kNs2, kNs3});

	auto stats = leader->GetReplicationStats(cluster::kAsyncReplStatsType);
	WrSerializer wser;
	stats.GetJSON(wser);
	ASSERT_EQ(stats.nodeStats.size(), 3) << wser.Slice();
	ASSERT_EQ(stats.nodeStats[0].namespaces, kFollowerNsList1) << wser.Slice();
	ASSERT_EQ(stats.nodeStats[1].namespaces, kFollowerNsList2) << wser.Slice();
	ASSERT_EQ(stats.nodeStats[2].namespaces, kFollowerNsList3) << wser.Slice();
}

TEST_F(CascadeReplicationApi, NonInterceptingSeparateSlaveNsLists) {
	// Check replication with non-intercepting separate nodes namespace lists
	/*
				 leader
			 /      |    \
			1       2    3
		(ns1)     (ns2) (*-ns3)
	*/
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "NonInterceptingSeparateSlaveNsLists"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");
	const std::string kNs1 = "ns1";
	const std::string kNs2 = "ns2";
	const std::string kNs3 = "ns3";

	std::vector<FollowerConfig> clusterConfig = {FollowerConfig{-1}, FollowerConfig{0, {{kNs1}}}, FollowerConfig{0, {{kNs2}}},
												 FollowerConfig{0}};
	auto cluster = CreateConfiguration(clusterConfig, 10, kDbPathMaster, {kNs3});

	// Insert few rows to each namespace
	auto leader = cluster.Get(0);
	std::vector<TestNamespace1> testNss = {TestNamespace1{leader, kNs1}, TestNamespace1{leader, kNs2}, TestNamespace1{leader, kNs3}};
	const unsigned int n1 = 20;
	for (auto& ns : testNss) {
		ns.AddRows(leader, 0, n1);
	}

	WaitSync(leader, cluster.Get(1), kNs1);
	WaitSync(leader, cluster.Get(2), kNs2);
	WaitSync(leader, cluster.Get(3), kNs3);
	ValidateNsList(cluster.Get(1), clusterConfig[1].nsList.value());  // NOLINT(bugprone-unchecked-optional-access)
	ValidateNsList(cluster.Get(2), clusterConfig[2].nsList.value());  // NOLINT(bugprone-unchecked-optional-access)
	ValidateNsList(cluster.Get(3), {kNs3});
}

TEST_F(CascadeReplicationApi, MasterSlaveSlave2) {
	// Check WAL/force sync on cascade setups
	auto SimpleTest = [this](const std::vector<int>& clusterConfig) {
		const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "MasterSlaveSlave2"));
		std::ignore = fs::RmDirAll(kBaseDbPath);
		const std::string kDbPathMaster(kBaseDbPath + "/test_");
		const int serverId = 5;
		auto cluster = CreateConfiguration(clusterConfig, serverId, kDbPathMaster);
		UpdateReplTokensByConfiguration(cluster, clusterConfig);

		auto master = cluster.Get(0);
		TestNamespace1 ns1(master);

		const int count = 1000;
		ns1.AddRows(master, 0, count);

		for (size_t i = 1; i < cluster.Size(); i++) {
			WaitSync(master, cluster.Get(i), ns1.nsName_);
		}

		std::vector<std::vector<int>> results;
		for (size_t i = 0; i < clusterConfig.size(); i++) {
			results.emplace_back();
			ns1.GetData(cluster.Get(i), results.back());
		}

		for (size_t i = 1; i < results.size(); ++i) {
			EXPECT_TRUE((results[0] == results[i]));
		}
	};

	{
		/*
				m
				|
				1
				|
				2
		*/
		std::vector<int> clusterConfig = {-1, 0, 1};
		SimpleTest(clusterConfig);
	}
	{
		/*
				m
			   / \
			  1   2
			  |   | \
			  3   4  5
		*/

		std::vector<int> clusterConfig = {-1, 0, 0, 1, 2, 2};
		SimpleTest(clusterConfig);
	}
}

#if !defined(REINDEX_WITH_TSAN)
TEST_F(CascadeReplicationApi, MasterSlaveSlaveReload) {
	// Check synchronization continous nodes' restarting
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "MasterSlaveSlaveReload"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");
	const int serverId = 5;
	std::atomic_bool stopRestartServerThread(false);

	/*
			m
		   / \
		  1   2
		  |   | \
		  3   4  5
	*/
	const std::vector<int> clusterConfig = {-1, 0, 0, 1, 2, 2};
	auto cluster = CreateConfiguration(clusterConfig, serverId, kDbPathMaster);
	UpdateReplTokensByConfiguration(cluster, clusterConfig);

	auto leader = cluster.Get(0);
	TestNamespace1 ns1(leader);
	const int startId = 1000;
#ifdef REINDEX_WITH_ASAN
	const int n2 = 4000;
#else	// REINDEX_WITH_ASAN
	const int n2 = 20000;
#endif	// REINDEX_WITH_ASAN

	auto AddThread = [&leader, &ns1]() { ns1.AddRows(leader, startId, n2); };

	auto restartServer = [&cluster, &kDbPathMaster, &stopRestartServerThread]() {
		while (!stopRestartServerThread) {
			std::this_thread::sleep_for(std::chrono::milliseconds(500));
			int N = rand() % 3;
			cluster.RestartServer(N + 1, kDbPathMaster);
		}
	};

	std::thread insertThread(AddThread);
	std::thread restartThread(restartServer);

	insertThread.join();
	stopRestartServerThread = true;
	restartThread.join();
	//---------------------------

	for (size_t i = 1; i < cluster.Size(); ++i) {
		TestCout() << "Awaiting sync with " << i << std::endl;
		WaitSync(leader, cluster.Get(i), ns1.nsName_);
	}

	std::vector<std::vector<int>> results;

	Query qr = Query(ns1.nsName_).Sort("id", SortOrder::Desc);

	for (size_t i = 0; i < cluster.Size(); ++i) {
		results.emplace_back();
		ns1.GetData(cluster.Get(i), results.back());
	}

	for (size_t i = 1; i < results.size(); ++i) {
		EXPECT_TRUE((results[0] == results[i])) << i << "; size[0]: " << results[0].size() << "; size[i]: " << results[i].size();
	}
}
#endif

TEST_F(CascadeReplicationApi, TransactionTest) {
	// Check transactions replication for cascade setup
	/*
			m
			|
			1
			|
			2
			|
			3
			|
			4
	*/
	const std::string kDbPathMaster(fs::JoinPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "TransactionTest"), "test_"));
	const int serverId = 5;
	const std::vector<int> clusterConfig = {-1, 0, 1, 2, 3};
	auto cluster = CreateConfiguration(clusterConfig, serverId, kDbPathMaster);
	UpdateReplTokensByConfiguration(cluster, clusterConfig);
	const size_t kRows = 100;

	auto master = cluster.Get(0);
	TestNamespace1 ns1(master);

	ns1.AddRows(master, 0, kRows);

	for (size_t i = 1; i < cluster.Size(); i++) {
		WaitSync(master, cluster.Get(i), ns1.nsName_);
	}

	auto tr = master->api.reindexer->NewTransaction(ns1.nsName_);
	for (unsigned int i = 0; i < kRows; i++) {
		client::Item item = tr.NewItem();
		auto err = item.FromJSON("{\"id\":" + std::to_string(i + kRows * 10) + "}");
		ASSERT_TRUE(err.ok()) << err.what();
		err = tr.Upsert(std::move(item));
		ASSERT_TRUE(err.ok()) << err.what();
	}
	BaseApi::QueryResultsType qr;
	auto err = master->api.reindexer->CommitTransaction(tr, qr);
	ASSERT_TRUE(err.ok()) << err.what();

	for (size_t i = 1; i < cluster.Size(); i++) {
		WaitSync(master, cluster.Get(i), ns1.nsName_);
	}

	std::vector<std::vector<int>> results;
	for (size_t i = 0; i < cluster.Size(); i++) {
		results.emplace_back();
		ns1.GetData(cluster.Get(i), results.back());
	}

	for (size_t i = 1; i < results.size(); ++i) {
		EXPECT_TRUE((results[0] == results[i]));
	}
}

TEST_F(CascadeReplicationApi, TransactionCopyPolicyForceSync) {
	// Check transactions copy policy after force sync
	/*
			l
			|
			1
			|
			2
	*/
	constexpr std::string_view kJsonCfgNss = R"=({
		"namespaces": [
		{
			"namespace": "*",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 100000
		},
		{
			"namespace": "ns1",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 1
		}
		],
		"type": "namespaces"
	})=";
	const std::string kDbPathMaster(fs::JoinPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "TransactionCopyPolicyForceSync"), "test_"));
	constexpr int serverId = 5;
	constexpr size_t kRows = 100;
	const std::string nsName("ns1");

	auto nodes = CreateConfiguration({-1, 0, 1}, serverId, kDbPathMaster);
	for (size_t i = 0; i < nodes.Size(); ++i) {
		nodes.Get(i)->EnableAllProfilings();
	}

	// Set tx copy policy for the node '2' to 'always copy'
	ApplyConfig(nodes.Get(2), kJsonCfgNss);

	nodes.ShutdownServer(2);

	auto leader = nodes.Get(0);
	TestNamespace1 ns1(leader, nsName);
	WaitSync(leader, nodes.Get(1), nsName);

	// Restart node '2'
	nodes.InitServer(2, kDbPathMaster + std::to_string(2), "db", true);
	auto follower = nodes.Get(2);
	WaitSync(leader, follower, nsName);

	// Check copy tx events in the perfstats before tx
	CheckTxCopyEventsCount(follower, 0);

	// Apply tx
	ns1.AddRowsTx(leader, 0, kRows);
	WaitSync(leader, follower, nsName);

	// Check copy tx events in the perfstats after tx
	CheckTxCopyEventsCount(follower, 1);
}

TEST_F(CascadeReplicationApi, TransactionCopyPolicyWalSync) {
	// Check transactions copy policy during the wal sync
	/*
			m
			|
			1
	*/
	constexpr std::string_view kJsonCfgNss = R"=({
		"namespaces": [
		{
			"namespace": "*",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 100000
		},
		{
			"namespace": "ns1",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 1
		}
		],
		"type": "namespaces"
	})=";
	const std::string kDbPathMaster(fs::JoinPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "TransactionCopyPolicyWalSync"), "/test_"));
	constexpr int serverId = 5;
	constexpr size_t kRows = 100;
	const std::string nsName("ns1");

	auto nodes = CreateConfiguration({-1, 0}, serverId, kDbPathMaster);
	for (size_t i = 0; i < nodes.Size(); ++i) {
		nodes.Get(i)->EnableAllProfilings();
	}

	// Set tx copy policy for the node '1' to 'always copy'
	ApplyConfig(nodes.Get(1), kJsonCfgNss);

	auto leader = nodes.Get(0);
	TestNamespace1 ns1(leader, nsName);
	WaitSync(leader, nodes.Get(1), nsName);

	nodes.ShutdownServer(1);
	// Apply tx
	ns1.AddRowsTx(leader, 0, kRows);

	// Restart node '1'
	nodes.InitServer(1, kDbPathMaster + std::to_string(1), "db", true);
	WaitSync(leader, nodes.Get(1), nsName);

	// Check copy tx event in the perfstats
	CheckTxCopyEventsCount(nodes.Get(1), 1);
}

TEST_F(CascadeReplicationApi, ForceSync3Node) {
	// Check force-sync for cascade setup
	/*
			m
			|
			1
			|
			2
			|
			3
	*/
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "ForceSync3Node"));
	ServerControl masterSc;

	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	TestNamespace1 testns(master);
	testns.AddRows(master, 10, 1000);
	master->MakeLeader();

	ServerControl slave1;
	slave1.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave1", "db"));
	slave1.Get()->MakeFollower();
	master->AddFollower(slave1.Get());

	ServerControl slave2;
	slave2.InitServer(ServerControlConfig(2, ports.defaultRpcPort + 2, ports.defaultHttpPort + 2, kBaseDbPath + "/slave2", "db"));
	slave2.Get()->MakeFollower();
	slave1.Get()->AddFollower(slave2.Get());

	ServerControl slave3;
	slave3.InitServer(ServerControlConfig(3, ports.defaultRpcPort + 3, ports.defaultHttpPort + 3, kBaseDbPath + "/slave3", "db"));
	slave3.Get()->MakeFollower();
	slave2.Get()->AddFollower(slave3.Get());

	auto masterToken = randStringAlph(20);
	auto slave1Token = randStringAlph(20);
	auto slave2Token = randStringAlph(20);
	UpdateReplicationConfigs(master, masterToken, {});
	UpdateReplicationConfigs(slave1.Get(), slave1Token, masterToken);
	UpdateReplicationConfigs(slave2.Get(), slave2Token, slave1Token);
	UpdateReplicationConfigs(slave3.Get(), {}, slave2Token);

	WaitSync(master, slave1.Get(), testns.nsName_);
	WaitSync(master, slave2.Get(), testns.nsName_);
	WaitSync(master, slave3.Get(), testns.nsName_);

	std::vector<int> results_m;
	testns.GetData(master, results_m);

	std::vector<int> results_s1;
	testns.GetData(slave1.Get(), results_s1);

	std::vector<int> results_s2;
	testns.GetData(slave2.Get(), results_s2);

	std::vector<int> results_s3;
	testns.GetData(slave3.Get(), results_s3);

	EXPECT_TRUE(results_m == results_s1);
	EXPECT_TRUE(results_m == results_s2);
	EXPECT_TRUE(results_m == results_s3);
}

TEST_F(CascadeReplicationApi, NodeWithMasterAndSlaveNs1) {
	// Check syncing namespaces filtering and writable namespaces on slave
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "NodeWithMasterAndSlaveNs1"));
	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	master->MakeLeader();
	TestNamespace1 testns1(master, "ns1");
	testns1.AddRows(master, 11, 113);
	TestNamespace1 testns2(master, "ns2");
	testns2.AddRows(master, 11, 113);

	const unsigned int c1 = 5011;
	const unsigned int c2 = 6013;
	const unsigned int n = 121;
	ServerControl slaveSc;
	slaveSc.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave", "db"));
	auto slave = slaveSc.Get();
	slave->MakeFollower();
	TestNamespace1 testns3(slave, "ns3");
	testns3.AddRows(slave, c1, n);
	master->AddFollower(slave);
	testns3.AddRows(slave, c2, n);

	WaitSync(master, slave, testns1.nsName_);
	WaitSync(master, slave, testns2.nsName_);
	{
		std::vector<int> results_m;
		testns1.GetData(master, results_m);

		std::vector<int> results_s1;
		testns1.GetData(slave, results_s1);
		EXPECT_TRUE(results_m == results_s1);
	}
	{
		std::vector<int> results_m;
		testns2.GetData(master, results_m);

		std::vector<int> results_s1;
		testns2.GetData(slave, results_s1);
		EXPECT_TRUE(results_m == results_s1);
	}
	{
		std::vector<int> results_data;
		results_data.reserve(2 * size_t(n));
		for (unsigned int i = 0; i < n; i++) {
			results_data.push_back(c1 + i);
		}
		for (unsigned int i = 0; i < n; i++) {
			results_data.push_back(c2 + i);
		}

		std::vector<int> results_3;
		testns3.GetData(slave, results_3);
		EXPECT_TRUE(results_data == results_3);
	}
}

TEST_F(CascadeReplicationApi, NodeWithMasterAndSlaveNs2) {
	// Check existing namespace resync
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "NodeWithMasterAndSlaveNs2"));
	const unsigned int cm1 = 11;
	const unsigned int cm2 = 999;
	const unsigned int cm3 = 1999;
	const unsigned int nm = 113;

	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	TestNamespace1 testns1(master, "ns1");
	testns1.AddRows(master, cm1, nm);
	TestNamespace1 testns2(master, "ns2");
	testns2.AddRows(master, cm2, nm);

	const unsigned int c1 = 5001;
	const unsigned int c2 = 6007;
	const unsigned int n = 101;
	ServerControl slaveSc;
	slaveSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave", "db"));
	auto slave = slaveSc.Get();
	slave->MakeFollower();
	TestNamespace1 testns3(slave, "ns3");
	testns3.AddRows(slave, c1, n);
	TestNamespace1 testns4(slave, "ns1");
	testns4.AddRows(slave, c1, n);
	master->MakeLeader(AsyncReplicationConfigTest("leader", {}, true, true, 0, "node0"));
	master->AddFollower(slave, {{"ns1"}});
	testns3.AddRows(slave, c2, n);

	WaitSync(master, slave, testns1.nsName_);

	testns1.AddRows(master, cm3, nm);
	testns2.AddRows(master, cm2, nm);

	ASSERT_EQ(testns1.nsName_, testns4.nsName_);
	WaitSync(master, slave, testns1.nsName_);

	{
		std::vector<int> results_m;
		testns1.GetData(master, results_m);

		std::vector<int> results_s1;
		testns1.GetData(slave, results_s1);
		EXPECT_TRUE(results_m == results_s1);
	}
	{
		std::vector<int> results_data;
		results_data.reserve(2 * size_t(n));
		for (unsigned int i = 0; i < n; i++) {
			results_data.push_back(c1 + i);
		}
		for (unsigned int i = 0; i < n; i++) {
			results_data.push_back(c2 + i);
		}

		std::vector<int> results_3;
		results_3.reserve(results_data.size());
		testns3.GetData(slave, results_3);
		EXPECT_TRUE(results_data == results_3);
	}
}

TEST_F(CascadeReplicationApi, NodeWithMasterAndSlaveNs3) {
	// Check syncing namespaces filtering and writable namespaces on slave after role switch
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "NodeWithMasterAndSlaveNs3"));
	const unsigned int c1 = 5001;
	const unsigned int c2 = 6001;
	const unsigned int n = 101;
	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	master->MakeLeader();
	TestNamespace1 testns1(master, "ns1");
	testns1.AddRows(master, 11, n);
	TestNamespace1 testns2(master, "ns2");
	testns2.AddRows(master, 11, n);

	ServerControl slaveSc;
	slaveSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave", "db"));
	auto slave = slaveSc.Get();
	slave->MakeFollower();
	TestNamespace1 testns3(slave, "ns3");
	testns3.AddRows(slave, c1, n);
	TestNamespace1 testns4(slave, "ns1");
	testns4.AddRows(slave, c1, n);
	master->SetReplicationConfig(AsyncReplicationConfigTest("leader", {}, true, true, 0, "node0"));
	master->AddFollower(slave, {{"ns1"}});
	testns3.AddRows(slave, c2, n);

	ASSERT_EQ(testns1.nsName_, testns4.nsName_);
	WaitSync(master, slave, testns1.nsName_);

	slave->MakeLeader();
	master->SetReplicationConfig(AsyncReplicationConfigTest("leader", {}, true, true, 0, "node0", {}));
	slave->ResetReplicationRole();
	testns4.AddRows(slave, c1 + c2, n);

	std::vector<int> results_m;
	testns4.GetData(slave, results_m);
	ASSERT_TRUE(results_m.size() == size_t(n) * 2);
	ValidateNsList(master, {testns1.nsName_, testns2.nsName_});
	ValidateNsList(slave, {testns3.nsName_, testns4.nsName_});
}

TEST_F(CascadeReplicationApi, RenameError) {
	// Check if rename still returns error
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "ForceSync3Node"));
	ServerControl masterSc;

	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	TestNamespace1 testns(master);
	testns.AddRows(master, 10, 10);
	master->MakeLeader();

	ServerControl slave1;
	slave1.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave1", "db"));
	slave1.Get()->MakeFollower();
	master->AddFollower(slave1.Get());

	WaitSync(master, slave1.Get(), testns.nsName_);

	// Check if ns renaming is not posible in this config
	auto err = master->api.reindexer->RenameNamespace(testns.nsName_, "new_ns");
	ASSERT_EQ(err.code(), errParams) << err.what();
	std::vector<NamespaceDef> defs;
	err = master->api.reindexer->EnumNamespaces(defs, EnumNamespacesOpts().OnlyNames().HideSystem());
	ASSERT_EQ(defs.size(), 1);
	ASSERT_EQ(defs[0].name, testns.nsName_);
}

// TODO: Enable this test, when new repliation will support namesapce rename
TEST_F(CascadeReplicationApi, DISABLED_RenameSlaveNs) {
	// create on master ns1 and ns2
	// create on slave  ns1 and ns3 ,ns1 sync whith master
	// 1. check on slave rename ns3 to ns3Rename ok
	// 2. check on slave rename ns1 to ns1RenameSlave fail
	// create on master temporary ns (tmpNsName)
	// 3. check on master rename tmpNsName to tmpNsNameRename fail
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "RenameSlaveNs"));
	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
	auto master = masterSc.Get();
	TestNamespace1 testns1(master, "ns1");
	const unsigned int n = 101;
	testns1.AddRows(master, 11, n);
	master->MakeLeader();
	TestNamespace1 testns2(master, "ns2");
	testns1.AddRows(master, 10015, n);
	Error err = master->api.reindexer->RenameNamespace("ns2", "ns2Rename");
	ASSERT_TRUE(err.ok()) << err.what();

	ServerControl slaveSc;
	slaveSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave", "db"));
	auto slave = slaveSc.Get();
	TestNamespace1 testns3(slave, "ns3");
	unsigned int n3 = 1234;
	testns3.AddRows(slave, 5015, n3);
	// TestNamespace1 testns4(slave, "ns1");
	// std::string upDsn = "cproto://127.0.0.1:7770/db";
	// AsyncReplicationConfigTest::NsSet nsSet = {"ns1"};
	// ReplicationConfigTest configSlave("slave", false, true, 0, upDsn, "slave", nsSet);
	// slave->MakeFollower(0, configSlave);

	WaitSync(master, slave, testns1.nsName_);

	err = slave->api.reindexer->RenameNamespace("ns3", "ns3Rename");
	ASSERT_TRUE(err.ok()) << err.what();

	Query qr = Query("ns3Rename").Sort("id", SortOrder::Asc);
	BaseApi::QueryResultsType res;
	slave->api.Select(qr, res);
	std::vector<int> results_m;
	for (auto it : res) {
		WrSerializer ser;
		auto err = it.GetJSON(ser, false);
		EXPECT_TRUE(err.ok()) << err.what();
		gason::JsonParser parser;
		auto root = parser.Parse(ser.Slice());
		results_m.push_back(root["id"].As<int>());
	}
	ASSERT_TRUE(results_m.size() == n3);

	err = slave->api.reindexer->RenameNamespace("ns1", "ns1RenameSlave");
	ASSERT_FALSE(err.ok());

	// TODO: User can't create temporary namespace this way anymore. But we could try to rewrite this test, using CreateTemporary
	// std::string tmpNsName("tmpNsName");
	// NamespaceDef tmpNsDef = NamespaceDef(tmpNsName, StorageOpts().Enabled().CreateIfMissing());
	// tmpNsDef.AddIndex("id", "hash", "int", IndexOpts().PK());
	// tmpNsDef.isTemporary = true;
	// err = master->api.reindexer->AddNamespace(tmpNsDef);
	// ASSERT_TRUE(err.ok()) << err.what();
	// client::Item item = master->api.NewItem(tmpNsName);
	// err = item.FromJSON("{\"id\":" + std::to_string(10) + "}");
	// ASSERT_TRUE(err.ok()) << err.what();
	// err = master->api.reindexer->Upsert(tmpNsName, item);
	// ASSERT_TRUE(err.ok()) << err.what();
	// err = master->api.reindexer->RenameNamespace(tmpNsName, tmpNsName + "Rename");
	// ASSERT_FALSE(err.ok());

	// auto r1 = master->api.ExecSQL("Select * from " + tmpNsName);
	// ASSERT_EQ(r1.Count(), 1);
}

TEST_F(CascadeReplicationApi, Node3ApplyWal) {
	// Node configuration:
	//			master
	//			  |
	//			slave1
	//            |
	//          slave2
	// Checks applying syncNamespaceByWAL on slave1 and slave2 node.
	const auto& ports = GetDefaults();

	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "Node3ApplyWal"));
	const std::string kNsName = "ns1";
	const unsigned int n = 2;
	{
		ServerControl masterSc;
		ServerControl slave1Sc;
		ServerControl slave2Sc;
		masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
		auto master = masterSc.Get();
		master->MakeLeader();
		TestNamespace1 testns1(master, kNsName);
		testns1.AddRows(master, 3000, n);
		// start init of slave
		{
			slave1Sc.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave1", "db"));
			slave2Sc.InitServer(ServerControlConfig(2, ports.defaultRpcPort + 2, ports.defaultHttpPort + 2, kBaseDbPath + "/slave2", "db"));
			auto slave1 = slave1Sc.Get();
			auto slave2 = slave2Sc.Get();
			slave1->MakeFollower();
			master->AddFollower(slave1);
			slave2->MakeFollower();
			slave1->AddFollower(slave2);
			WaitSync(master, slave1, kNsName);
			WaitSync(master, slave2, kNsName);
		}
	}

	{
		ServerControl masterSc;
		masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));
		auto master = masterSc.Get();
		TestNamespace1 testns1(master, kNsName);
		testns1.AddRows(master, 30000, n);
	}
	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db"));

	ServerControl slave1Sc;
	slave1Sc.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave1", "db"));

	ServerControl slave2Sc;
	slave2Sc.InitServer(ServerControlConfig(2, ports.defaultRpcPort + 2, ports.defaultHttpPort + 2, kBaseDbPath + "/slave2", "db"));

	WaitSync(masterSc.Get(), slave1Sc.Get(), kNsName);
	WaitSync(masterSc.Get(), slave2Sc.Get(), kNsName);
}

static int64_t AwaitUpdatesReplication(const ServerControl::Interface::Ptr& node) {
	auto awaitTime = std::chrono::milliseconds(10000);
	constexpr auto step = std::chrono::milliseconds(100);
	cluster::ReplicationStats stats;
	WrSerializer ser;
	for (; awaitTime.count() > 0; awaitTime -= step) {
		stats = node->GetReplicationStats("async");
		assert(stats.nodeStats.size() == 1);
		ser.Reset();
		stats.GetJSON(ser);
		if (stats.pendingUpdatesCount == 0 && stats.nodeStats[0].updatesCount == 0) {
			return stats.updateDrops;
		}
		std::this_thread::sleep_for(step);
	}
	assertf(false, "Stats: {}", ser.Slice());
	return 0;
}

TEST_F(CascadeReplicationApi, RestrictUpdates) {
	// 1. create master node,
	// 2. set max updates size 1024 * 5 (actual size will be 1024 * 1024)
	// 3. add 5000 rows
	// 4. start slave node
	// 5. insert more (updates will be pended in queue due to force sync)
	// 6. wait sync
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "RestrictUpdates"));
	ServerControl masterSc;
	masterSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", "db", true, 1024 * 5));
	auto master = masterSc.Get();
	master->MakeLeader();

	ServerControl slaveSc;
	slaveSc.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/slave", "db"));
	auto slave = slaveSc.Get();
	slave->MakeFollower();

	TestNamespace1 testns1(master, "ns1");
	testns1.AddRows(master, 0, 2000, 10000);

	const int count = 400;
	const int from = 1000000;
	const std::string nsName("ns1");
	std::string dataString;
	for (size_t i = 0; i < 10000; ++i) {
		dataString.append("xxx");
	}

	master->AddFollower(slave);

	for (unsigned int i = 0; i < count; i++) {
		client::Item item = master->api.NewItem("ns1");
		std::string itemJson = fmt::format(R"json({{"id": {}, "data": "{}" }})json", i + from, dataString);
		auto err = item.Unsafe().FromJSON(itemJson);
		ASSERT_TRUE(err.ok()) << err.what();
		master->api.Upsert(nsName, item);
		ASSERT_TRUE(err.ok()) << err.what();
	}

	WaitSync(master, slave, nsName);

	const auto updatesDrops1 = AwaitUpdatesReplication(master);

	// Make sure, that replication is works fine after updates drop
	testns1.AddRows(master, 0, 100, 2000);
	WaitSync(master, slave, nsName);

	const auto updatesDrops2 = AwaitUpdatesReplication(master);
	if (!updatesDrops2 || !updatesDrops1) {
		// Mark test as skipped, because we didn't got any updates drops
		GTEST_SKIP();
	}
}

TEST_F(CascadeReplicationApi, LSNConflictWithSQLUpdate) {
	//  1. create leader/follower nodes,
	//  2. sync empty namespace
	//  3. shutdown follower
	//  4. add 20 rows
	//  5. perform full namespace update # here statement based replication could break the leader
	//  6. restart follower
	//  7. wait sync
	const auto& ports = GetDefaults();
	const std::string kBaseStoragePath = fs::JoinPath(ports.baseTestsetDbPath, "LSNConflictWithSQLUpdate");
	const std::string kNsName = "ns1";
	constexpr size_t kDataCount = 20;
	ServerControl leaderSc;
	leaderSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, fs::JoinPath(kBaseStoragePath, "leader"), "db",
											true, 1024 * 1024 * 1024));
	auto leader = leaderSc.Get();

	leader->MakeLeader();
	TestNamespace1 testns1(leader, kNsName);

	ServerControl followerSc;
	followerSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1,
											  fs::JoinPath(kBaseStoragePath, "follower"), "db", true));
	auto follower = followerSc.Get();
	follower->MakeFollower();
	leader->AddFollower(follower);
	WaitSync(leader, follower, kNsName);

	follower.reset();
	followerSc.Stop();
	followerSc.Drop();
	testns1.AddRows(leader, 0, kDataCount);
	client::QueryResults qr;
	leader->api.Update(Query(kNsName).Set("new_data", "some string value"), qr);
	ASSERT_EQ(qr.Count(), kDataCount);

	followerSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1,
											  fs::JoinPath(kBaseStoragePath, "follower"), "db", true));
	WaitSync(leader, followerSc.Get(), kNsName);
}

#if !defined(REINDEX_WITH_TSAN)
TEST_F(CascadeReplicationApi, ConcurrentForceSync) {
	/*
	 * Check concurrent force sync and updates subscription on nodes 1, 2 and 3
		 m
		 |
		 1
		/ \
	   2  3
	*/
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "ConcurrentForceSync"));
	const std::string kDbName("db");
	const std::vector<std::string> kNsList = {"ns1", "ns2", "ns3", "ns4"};
	const size_t kNsSyncCount = 3;

	std::vector<ServerControl> nodes;
	auto createFollower = [&kBaseDbPath, &kDbName, &nodes, &kNsList, &ports](const ServerPtr& leader) {
		size_t id = nodes.size();
		nodes.emplace_back();
		nodes.back().InitServer(ServerControlConfig(id, ports.defaultRpcPort + id, ports.defaultHttpPort + id,
													kBaseDbPath + "/slave" + std::to_string(id), kDbName));
		AsyncReplicationConfigTest::NsSet nsSet;
		for (size_t i = 0; i < kNsSyncCount; ++i) {
			nsSet.emplace(kNsList[i]);
		}
		auto follower = nodes.back().Get();
		follower->SetReplicationConfig(
			AsyncReplicationConfigTest{"follower", {}, false, true, int(id), "node_" + std::to_string(id), std::move(nsSet)});
		leader->AddFollower(follower);
		return follower;
	};

	// Create leader
	ServerPtr leader;
	{
		nodes.emplace_back();
		nodes.back().InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/master", kDbName));
		AsyncReplicationConfigTest::NsSet nsSet;
		for (size_t i = 0; i < kNsSyncCount; ++i) {
			nsSet.emplace(kNsList[i]);
		}
		leader = nodes.back().Get();
		leader->SetReplicationConfig(AsyncReplicationConfigTest{"leader", {}, false, true, 0, "node_0", std::move(nsSet)});
	}

	// Fill leader's data
#ifdef REINDEX_WITH_ASAN
	const size_t kRows = 2000;
	const size_t kDataBytes = 100;
#else	// REINDEX_WITH_ASAN
	const size_t kRows = 10000;
	const size_t kDataBytes = 1000;
#endif	// REINDEX_WITH_ASAN
	std::vector<TestNamespace1> testNsList;
	for (auto& ns : kNsList) {
		testNsList.emplace_back(nodes[0].Get(), ns);
		testNsList.back().AddRows(nodes[0].Get(), 0, kRows, kDataBytes);
	}

	// Create semileader
	auto semiNode = createFollower(leader);

	// Create slaves
	createFollower(semiNode);
	createFollower(semiNode);

	auto masterToken = randStringAlph(20);
	auto semiNodeToken = randStringAlph(20);
	UpdateReplicationConfigs(nodes[0].Get(), masterToken, {});
	UpdateReplicationConfigs(nodes[1].Get(), semiNodeToken, masterToken);
	UpdateReplicationConfigs(nodes[2].Get(), {}, semiNodeToken);
	UpdateReplicationConfigs(nodes[2].Get(), {}, semiNodeToken);

	for (size_t i = 1; i < nodes.size(); i++) {
		for (size_t j = 0; j < kNsSyncCount; ++j) {
			WaitSync(leader, nodes[i].Get(), kNsList[j]);
		}
	}

	// Add one more row to master
	for (auto& ns : testNsList) {
		ns.AddRows(nodes[0].Get(), kRows, 1, kDataBytes);
	}

	for (size_t i = 0; i < kNsSyncCount; ++i) {
		std::vector<std::vector<int>> results;
		for (size_t j = 0; j < nodes.size(); j++) {
			results.emplace_back();
			WaitSync(nodes[0].Get(), nodes[j].Get(), kNsList[i]);
			testNsList[i].GetData(nodes[j].Get(), results.back());
		}

		for (size_t j = 1; j < results.size(); ++j) {
			EXPECT_TRUE((results[0] == results[j]));
		}
	}

	// Allow server to handle disconnects and remove temporary namespaces
	std::this_thread::sleep_for(std::chrono::seconds(2));

	std::vector<std::string> syncNsList(kNsSyncCount);
	std::copy(kNsList.begin(), kNsList.begin() + kNsSyncCount, syncNsList.begin());
	for (size_t i = 0; i < nodes.size(); ++i) {
		if (i == 0) {
			ValidateNsList(nodes[i].Get(), kNsList);
		} else {
			ValidateNsList(nodes[i].Get(), syncNsList);
		}
	}
}
#endif	// !defined(REINDEX_WITH_TSAN)

static void AwaitReplicationRole(const ServerControl::Interface::Ptr& node, std::string_view ns, ClusterOperationStatus::Role role) {
	SCOPED_TRACE(std::string(ns));
	const auto deadline{std::chrono::steady_clock::now() + std::chrono::seconds{15}};
	auto actualRole{node->GetState(ns).role};
	while (actualRole != role && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds{10});
		actualRole = node->GetState(ns).role;
	}
	ASSERT_EQ(actualRole, role);
}

TEST_F(CascadeReplicationApi, WriteIntoSlaveNsAfterReconfiguration) {
	// Check if it is possible to write in slave's ns after removing this ns from replication ns list
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "WriteIntoSlaveNsAfterReconfiguration/node_"));
	constexpr size_t n = 5;
	const int kServerId = 5;
	const std::string kNs1 = "ns1";
	const std::string kNs2 = "ns2";
	int manualItemId = 5;
	auto cluster = CreateConfiguration({-1, 0}, kServerId, kBaseDbPath);
	TestNamespace1 testns1(cluster.Get(0), kNs1);
	testns1.AddRows(cluster.Get(0), 0, n);
	TestNamespace1 testns2(cluster.Get(0), kNs2);
	testns2.AddRows(cluster.Get(0), 1, n);

	WaitSync(cluster.Get(0), cluster.Get(1), kNs1);
	WaitSync(cluster.Get(0), cluster.Get(1), kNs2);

	auto createItem = [](const ServerPtr& node, const std::string& ns, int itemId) -> client::Item {
		client::Item item = node->api.NewItem(ns);
		auto err = item.FromJSON("{\"id\":" + std::to_string(itemId) + "}");
		EXPECT_TRUE(err.ok()) << err.what();
		return item;
	};

	auto item = createItem(cluster.Get(1), kNs1, manualItemId);
	auto err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
	item = createItem(cluster.Get(1), kNs2, manualItemId);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();

	// Remove ns1 from replication config
	{
		auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
		config.namespaces = {kNs2};
		cluster.Get(0)->SetReplicationConfig(config);
		// Await for replicator startup
		testns1.AddRows(cluster.Get(0), 100, n);
		testns2.AddRows(cluster.Get(0), 100, n);
		WaitSync(cluster.Get(0), cluster.Get(1), kNs2);
	}

	ASSERT_NO_FATAL_FAILURE(AwaitReplicationRole(cluster.Get(1), kNs1, ClusterOperationStatus::Role::None));
	item = createItem(cluster.Get(1), kNs1, manualItemId);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_TRUE(err.ok()) << err.what();
	item = createItem(cluster.Get(1), kNs2, manualItemId++);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs2, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
	WaitSync(cluster.Get(0), cluster.Get(1), kNs2);

	// Restart slave
	cluster.RestartServer(1, kBaseDbPath);

	item = createItem(cluster.Get(1), kNs1, manualItemId);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_TRUE(err.ok()) << err.what();
	item = createItem(cluster.Get(1), kNs2, manualItemId++);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs2, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();

	auto validateItemsCount = [](const ServerPtr& node, const std::string& nsName, size_t expectedCnt) {
		BaseApi::QueryResultsType qr = node->api.Select(Query(nsName));
		EXPECT_EQ(qr.Count(), expectedCnt);
	};
	validateItemsCount(cluster.Get(0), kNs1, 2 * n);
	validateItemsCount(cluster.Get(0), kNs2, 2 * n);
	validateItemsCount(cluster.Get(1), kNs1, n + 2);
	validateItemsCount(cluster.Get(1), kNs2, 2 * n);

	// Enable slave mode for ns1
	{
		AsyncReplicationConfigTest::NsSet nsSet = {kNs1, kNs2};
		auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
		config.namespaces = {kNs1, kNs2};
		cluster.Get(0)->SetReplicationConfig(config);
		WaitSync(cluster.Get(0), cluster.Get(1), kNs1);
		WaitSync(cluster.Get(0), cluster.Get(1), kNs2);
	}

	item = createItem(cluster.Get(1), kNs1, manualItemId);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
	item = createItem(cluster.Get(1), kNs2, manualItemId);
	err = cluster.Get(1)->api.reindexer->Upsert(kNs1, item);
	ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();

	testns1.AddRows(cluster.Get(0), 200, n);
	testns2.AddRows(cluster.Get(0), 200, n);
	WaitSync(cluster.Get(0), cluster.Get(1), kNs1);
	WaitSync(cluster.Get(0), cluster.Get(1), kNs2);
	validateItemsCount(cluster.Get(0), kNs1, 3 * n);
	validateItemsCount(cluster.Get(0), kNs2, 3 * n);
	validateItemsCount(cluster.Get(1), kNs1, 3 * n);
	validateItemsCount(cluster.Get(1), kNs2, 3 * n);
}

static void CheckReplicationWriteAccess(const ServerControl::Interface::Ptr& node, std::string_view ns, bool writable) {
	SCOPED_TRACE(std::string(ns));
	const auto expectedRole = writable ? ClusterOperationStatus::Role::None : ClusterOperationStatus::Role::SimpleReplica;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationRole(node, ns, expectedRole));
	auto item = node->api.NewItem(ns);
	const auto parseError{item.FromJSON(R"json({"id":1000})json")};
	ASSERT_TRUE(parseError.ok()) << parseError.what();
	const auto err = node->api.reindexer->Upsert(ns, item);
	ASSERT_EQ(err.code(), writable ? errOK : errWrongReplicationData) << err.what();
	if (!writable) {
		EXPECT_EQ(err.whatStr(), fmt::format("Can't modify replica's ns '{}' without origin LSN", ns));
	}
}

TEST_F(CascadeReplicationApi, AutomaticRoleResetWhenNamespacesNarrowedOnMultipleNodes) {
	const std::string dbPath =
		fs::JoinPath(GetDefaults().baseTestsetDbPath, "AutomaticRoleResetWhenNamespacesNarrowedOnMultipleNodes/node_");
	const std::string ns1 = "ns1";
	const std::string ns2 = "ns2";
	const std::string ns3 = "ns3";
	auto cluster =
		CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0, std::vector{ns1, ns2, ns3}}, FollowerConfig{0, std::vector{ns1, ns2}},
							 FollowerConfig{0, std::vector{ns2, ns3}}, FollowerConfig{1}},
							20, dbPath, {ns1, ns2, ns3});
	TestNamespace1 first{cluster.Get(0), ns1};
	TestNamespace1 second{cluster.Get(0), ns2};
	TestNamespace1 third{cluster.Get(0), ns3};
	first.AddRows(cluster.Get(0), 0, 5);
	second.AddRows(cluster.Get(0), 0, 5);
	third.AddRows(cluster.Get(0), 0, 5);
	for (const auto& ns : {ns1, ns2, ns3}) {
		WaitSync(cluster.Get(0), cluster.Get(1), ns);
		WaitSync(cluster.Get(1), cluster.Get(4), ns);
	}
	for (const auto& ns : {ns1, ns2}) {
		WaitSync(cluster.Get(0), cluster.Get(2), ns);
	}
	for (const auto& ns : {ns2, ns3}) {
		WaitSync(cluster.Get(0), cluster.Get(3), ns);
	}
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns2, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), ns1, false));

	auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
	ASSERT_EQ(config.nodes.size(), 3);
	config.nodes[0].nsList = AsyncReplicationConfigTest::NsSet{ns1};
	config.nodes[1].nsList = AsyncReplicationConfigTest::NsSet{ns2};
	cluster.Get(0)->SetReplicationConfig(config);

	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns1, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns2, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns3, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), ns1, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), ns2, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns2, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns3, false));

	// Resetting the intermediate node must not release replicas farther down the cascade.
	for (const auto& ns : {ns1, ns2, ns3}) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(4), ns, false));
	}
	ASSERT_NO_FATAL_FAILURE(second.AddRows(cluster.Get(1), 20, 5));
	ASSERT_NO_FATAL_FAILURE(third.AddRows(cluster.Get(1), 20, 5));

	first.AddRows(cluster.Get(0), 10, 5);
	second.AddRows(cluster.Get(0), 10, 5);
	third.AddRows(cluster.Get(0), 10, 5);
	WaitSync(cluster.Get(0), cluster.Get(1), ns1);
	WaitSync(cluster.Get(0), cluster.Get(2), ns2);
	WaitSync(cluster.Get(0), cluster.Get(3), ns2);
	WaitSync(cluster.Get(0), cluster.Get(3), ns3);
	for (const auto& ns : {ns1, ns2, ns3}) {
		SCOPED_TRACE(ns);
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(1), cluster.Get(4), ns));
		const int firstId{ns == ns1 ? 10 : 20};
		for (int id = firstId; id < firstId + 5; ++id) {
			EXPECT_EQ(cluster.Get(4)->api.Select(Query(ns).Where("id", CondEq, id)).Count(), 1) << "id=" << id;
		}
	}
}

TEST_F(CascadeReplicationApi, AutomaticRoleResetWhenSomeNodesRemoved) {
	const std::string dbPath = fs::JoinPath(GetDefaults().baseTestsetDbPath, "AutomaticRoleResetWhenSomeNodesRemoved/node_");
	const std::string ns1 = "ns1";
	const std::string ns2 = "ns2";
	const std::string foreignNs = "foreign_ns";
	const std::string followerOnlyNs{"follower_only"};
	auto cluster = CreateConfiguration(
		{FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{0, std::vector{ns1}}, FollowerConfig{0}, FollowerConfig{-1}}, 20, dbPath,
		{});
	TestNamespace1 first{cluster.Get(0), ns1};
	TestNamespace1 second{cluster.Get(0), ns2};
	TestNamespace1 foreign{cluster.Get(4), foreignNs};
	first.AddRows(cluster.Get(0), 0, 5);
	second.AddRows(cluster.Get(0), 0, 5);
	foreign.AddRows(cluster.Get(4), 0, 5);

	cluster.Get(4)->AddFollower(cluster.Get(1), std::vector{foreignNs});
	for (size_t node : {1, 3}) {
		WaitSync(cluster.Get(0), cluster.Get(node), ns1);
		WaitSync(cluster.Get(0), cluster.Get(node), ns2);
	}
	WaitSync(cluster.Get(0), cluster.Get(2), ns1);
	WaitSync(cluster.Get(4), cluster.Get(1), foreignNs);
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns1, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), ns1, false));

	auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
	ASSERT_EQ(config.nodes.size(), 3);
	ASSERT_TRUE(config.namespaces.empty());
	// A follower-only namespace must be preserved even with this leader's server_id.
	TestNamespace1 followerOnly{cluster.Get(1), followerOnlyNs};
	net::ev::dynamic_loop loop;
	loop.spawn([&loop, &config] {
		client::CoroReindexer client;
		auto err{client.Connect(config.nodes[0].dsn, loop)};
		ASSERT_TRUE(err.ok()) << err.what();
		err = client.WithEmitterServerId(config.serverId)
				  .SetClusterOperationStatus("follower_only",
											 ClusterOperationStatus{{config.serverId, ClusterOperationStatus::Role::SimpleReplica}});
		ASSERT_TRUE(err.ok()) << err.what();
		client.Stop();
	});
	loop.run();
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), followerOnlyNs, false));
	config.nodes.erase(config.nodes.begin(), config.nodes.begin() + 2);
	cluster.Get(0)->SetReplicationConfig(config);

	// One removed node used [*], the other had an explicit namespace list.
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns1, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), ns2, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), ns1, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns1, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns2, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), foreignNs, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), followerOnlyNs, false));

	first.AddRows(cluster.Get(0), 10, 5);
	second.AddRows(cluster.Get(0), 10, 5);
	foreign.AddRows(cluster.Get(4), 10, 5);
	WaitSync(cluster.Get(0), cluster.Get(3), ns1);
	WaitSync(cluster.Get(0), cluster.Get(3), ns2);
	WaitSync(cluster.Get(4), cluster.Get(1), foreignNs);
}

TEST_F(CascadeReplicationApi, AutomaticWildcardResetContinuesAfterTokenErrors) {
	const auto dbPath = fs::JoinPath(GetDefaults().baseTestsetDbPath, "AutomaticWildcardResetContinuesAfterTokenErrors/");
	const std::vector<std::string> namespaces{"first", "second", "third"};
	// Keep the denied token in place until each asynchronous reset finishes and its cluster is destroyed.
	for (const auto& denied : namespaces) {
		SCOPED_TRACE(denied);
		auto cluster = CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0}}, 20, dbPath + denied + "/node_", {});
		for (const auto& ns : namespaces) {
			TestNamespace1 data{cluster.Get(0), ns};
			data.AddRows(cluster.Get(0), 0, 5);
			ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), ns));
		}
		cluster.Get(1)->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName{denied}, "wrong-token"}});
		auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
		config.nodes.clear();
		cluster.Get(0)->SetReplicationConfig(config);
		for (const auto& ns : namespaces) {
			if (ns != denied) {
				ASSERT_NO_FATAL_FAILURE(AwaitReplicationRole(cluster.Get(1), ns, ClusterOperationStatus::Role::None));
			}
		}
		EXPECT_EQ(cluster.Get(1)->GetState(denied).role, ClusterOperationStatus::Role::SimpleReplica);
	}
}

static void SynchronizeReplicationRoles(const ServerControl::Interface::Ptr& leader) {
	constexpr std::string_view action{R"({"type":"action","action":{"command":"synchronize_replication_roles"}})"};
	ASSERT_NO_FATAL_FAILURE(leader->api.UpsertJSON(kConfigNamespace, action));
}

TEST_F(CascadeReplicationApi, SynchronizeReplicationRolesViaConfigAction) {
	const auto dbPath = fs::JoinPath(GetDefaults().baseTestsetDbPath, "SynchronizeReplicationRolesViaConfigAction/node_");
	const std::string active{"active"}, removed{"removed"};
	auto cluster = CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{0}}, 20, dbPath, {active, removed});
	TestNamespace1 activeNs{cluster.Get(0), active};
	TestNamespace1 removedNs{cluster.Get(0), removed};
	activeNs.AddRows(cluster.Get(0), 0, 5);
	removedNs.AddRows(cluster.Get(0), 0, 5);
	for (size_t node : {1, 2}) {
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), removed));
	}
	// Leave obsolete follower roles behind by making both automatic resets fail.
	cluster.Get(1)->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName{removed}, "wrong-token"}});
	cluster.ShutdownServer(2);
	auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
	config.namespaces = {active};
	cluster.Get(0)->SetReplicationConfig(config);
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), removed, false));
	ApplyConfig(cluster.Get(1), R"({"type":"replication","replication":{"server_id":21,"cluster_id":2,
		"admissible_replication_tokens":[]}})");

	constexpr std::string_view action = R"({"type":"action","action":{"command":"synchronize_replication_roles"}})";
	// The unavailable node must not prevent the action from releasing the reachable follower.
	ASSERT_NO_FATAL_FAILURE(cluster.Get(0)->api.UpsertJSON(kConfigNamespace, action));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), removed, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), active, false));
	ASSERT_NO_FATAL_FAILURE(cluster.Get(0)->api.UpsertJSON(kConfigNamespace, action));

	auto item = cluster.Get(1)->api.NewItem(kConfigNamespace);
	ASSERT_TRUE(item.FromJSON(action).ok());
	const auto err = cluster.Get(1)->api.reindexer->Upsert(kConfigNamespace, item);
	EXPECT_EQ(err.code(), errLogic) << err.what();
	EXPECT_STREQ(err.what(), "Replication role synchronization requires outgoing replication targets");
}

TEST_F(CascadeReplicationApi, SynchronizeReplicationRolesForMixedConfiguration) {
	const std::string dbPath{fs::JoinPath(GetDefaults().baseTestsetDbPath, "SynchronizeReplicationRolesForMixedConfiguration/node_")};
	const std::string active{"active"}, removed{"removed"}, foreign{"foreign"}, local{"local"};
	auto cluster{CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{0, std::vector{active, removed}},
									  FollowerConfig{0, std::vector<std::string>{}}, FollowerConfig{-1}, FollowerConfig{1}},
									 20, dbPath, {active, removed})};
	// The intermediate node forwards replication while keeping its incoming follower roles on reconfiguration.
	auto intermediateConfig{cluster.Get(1)->GetServerConfig(ServerControl::ConfigType::Namespace)};
	intermediateConfig.role = "follower";
	cluster.Get(1)->SetReplicationConfig(intermediateConfig);
	TestNamespace1 activeNs{cluster.Get(0), active};
	TestNamespace1 removedNs{cluster.Get(0), removed};
	TestNamespace1 foreignNs{cluster.Get(4), foreign};
	TestNamespace1 localNs{cluster.Get(2), local};
	activeNs.AddRows(cluster.Get(0), 0, 5);
	removedNs.AddRows(cluster.Get(0), 0, 5);
	foreignNs.AddRows(cluster.Get(4), 0, 5);
	localNs.AddRows(cluster.Get(2), 0, 5);
	const auto foreignToken{randStringAlph(20)};
	cluster.Get(4)->UpdateConfigReplTokens(foreignToken);
	cluster.Get(1)->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName{foreign}, foreignToken}});
	cluster.Get(4)->AddFollower(cluster.Get(1), std::vector{foreign});
	for (size_t node : {1, 2, 3}) {
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), removed));
	}
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(4), cluster.Get(1), foreign));
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(1), cluster.Get(5), removed));
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(1)));
	auto config{cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace)};
	config.namespaces.clear();
	cluster.Get(0)->SetReplicationConfig(config);
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	for (size_t node : {1, 2, 3}) {
		EXPECT_EQ(cluster.Get(node)->GetState(active).role, ClusterOperationStatus::Role::SimpleReplica);
		EXPECT_EQ(cluster.Get(node)->GetState(removed).role, ClusterOperationStatus::Role::SimpleReplica);
	}
	for (size_t node : {1, 2}) {
		cluster.Get(node)->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName{removed}, "wrong-token"}});
	}
	config.namespaces = {active};
	config.nodes[1].nsList = AsyncReplicationConfigTest::NsSet{active};
	cluster.Get(0)->SetReplicationConfig(config);
	for (size_t node : {1, 2}) {
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, false));
	}
	ApplyConfig(cluster.Get(1), fmt::format(R"({{"type":"replication","replication":{{"server_id":21,"cluster_id":2,
		"admissible_replication_tokens":[{{"token":"{}","namespaces":["foreign"]}}]}}}})",
											foreignToken));
	ApplyConfig(cluster.Get(2), R"({"type":"replication","replication":{"server_id":22,"cluster_id":2,
		"admissible_replication_tokens":[]}})");

	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	for (size_t node : {1, 2}) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, true));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), active, false));
	}
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), active, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), removed, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), foreign, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(2), local, true));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(5), removed, false));
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(1), cluster.Get(5), removed));

	// Repeating the command leaves already released namespaces and other leaders alone.
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	for (size_t node : {1, 2}) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, true));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), active, false));
	}
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), foreign, false));
	activeNs.AddRows(cluster.Get(0), 10, 5);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), active));
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(2), active));
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(3), active));
	removedNs.AddRows(cluster.Get(0), 10, 5);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(3), removed));
	foreignNs.AddRows(cluster.Get(4), 10, 5);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(4), cluster.Get(1), foreign));
}

TEST_F(CascadeReplicationApi, SynchronizeReplicationRolesWithUnavailableNodes) {
	const std::string dbPath{fs::JoinPath(GetDefaults().baseTestsetDbPath, "SynchronizeReplicationRolesWithUnavailableNodes/node_")};
	const std::string active{"active"}, removed{"removed"};
	auto cluster{CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{0}, FollowerConfig{0}, FollowerConfig{0}}, 20,
									 dbPath, {active, removed})};
	TestNamespace1 activeNs{cluster.Get(0), active};
	TestNamespace1 removedNs{cluster.Get(0), removed};
	activeNs.AddRows(cluster.Get(0), 0, 5);
	removedNs.AddRows(cluster.Get(0), 0, 5);
	for (size_t node = 1; node < cluster.Size(); ++node) {
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), removed));
	}
	for (size_t node = 1; node < cluster.Size(); ++node) {
		cluster.ShutdownServer(node);
	}
	auto config{cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace)};
	config.namespaces = {active};
	cluster.Get(0)->SetReplicationConfig(config);
	// The reconfiguration schedules an asynchronous role reset, which could reach a follower restarted below.
	// Role sync tasks are executed sequentially, so this synchronous action returns only after the automatic reset
	// has failed on the unavailable followers. With all followers down, the action itself does not reset anything.
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	for (size_t node : {1, 3}) {
		cluster.InitServer(node, dbPath + std::to_string(node), "db", true);
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, false));
	}
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	for (size_t node : {1, 3}) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, true));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), active, false));
	}
	for (size_t node : {2, 4}) {
		cluster.InitServer(node, dbPath + std::to_string(node), "db", true);
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, false));
	}

	// A retry also releases namespaces on the recovered nodes.
	ASSERT_NO_FATAL_FAILURE(SynchronizeReplicationRoles(cluster.Get(0)));
	activeNs.AddRows(cluster.Get(0), 10, 5);
	for (size_t node = 1; node < cluster.Size(); ++node) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), removed, true));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), active, false));
		ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(node), active));
	}
}

TEST_F(CascadeReplicationApi, AutomaticRoleResetWhenWildcardReplacedWithExplicitNamespaces) {
	const std::string dbPath =
		fs::JoinPath(GetDefaults().baseTestsetDbPath, "AutomaticRoleResetWhenWildcardReplacedWithExplicitNamespaces/node_");
	const std::string ns1 = "ns1";
	const std::string ns2 = "ns2";
	const std::string ns3 = "ns3";
	auto cluster = CreateConfiguration({FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{0}, FollowerConfig{0, std::vector{ns1, ns3}}},
									   20, dbPath, {});
	TestNamespace1 first{cluster.Get(0), ns1};
	TestNamespace1 second{cluster.Get(0), ns2};
	TestNamespace1 third{cluster.Get(0), ns3};
	first.AddRows(cluster.Get(0), 0, 5);
	second.AddRows(cluster.Get(0), 0, 5);
	third.AddRows(cluster.Get(0), 0, 5);
	for (size_t node : {1, 2}) {
		for (const auto& ns : {ns1, ns2, ns3}) {
			WaitSync(cluster.Get(0), cluster.Get(node), ns);
		}
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), ns3, false));
	}
	WaitSync(cluster.Get(0), cluster.Get(3), ns1);
	WaitSync(cluster.Get(0), cluster.Get(3), ns3);

	auto config = cluster.Get(0)->GetServerConfig(ServerControl::ConfigType::Namespace);
	ASSERT_TRUE(config.namespaces.empty());
	// Automatic reset must leave namespaces absent on the leader unchanged, even if leader IDs match.
	TestNamespace1 orphan{cluster.Get(1), "orphan"};
	TestNamespace1 foreign{cluster.Get(1), "foreign"};
	net::ev::dynamic_loop loop;
	loop.spawn([&] {
		client::CoroReindexer client;
		auto err{client.Connect(config.nodes[0].dsn, loop)};
		ASSERT_TRUE(err.ok()) << err.what();
		err = client.WithEmitterServerId(config.serverId)
				  .SetClusterOperationStatus("orphan",
											 ClusterOperationStatus{{config.serverId, ClusterOperationStatus::Role::SimpleReplica}});
		ASSERT_TRUE(err.ok()) << err.what();
		constexpr int kForeignLeaderId = 99;
		err = client.WithEmitterServerId(kForeignLeaderId)
				  .SetClusterOperationStatus("foreign",
											 ClusterOperationStatus{{kForeignLeaderId, ClusterOperationStatus::Role::SimpleReplica}});
		ASSERT_TRUE(err.ok()) << err.what();
		client.Stop();
	});
	loop.run();
	config.namespaces = {ns1, ns2};
	cluster.Get(0)->SetReplicationConfig(config);

	for (size_t node : {1, 2}) {
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), ns1, false));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), ns2, false));
		ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(node), ns3, true));
	}
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), "orphan", false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(1), "foreign", false));
	// A node's own namespace list overrides the changed global list.
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns1, false));
	ASSERT_NO_FATAL_FAILURE(CheckReplicationWriteAccess(cluster.Get(3), ns3, false));

	first.AddRows(cluster.Get(0), 10, 5);
	second.AddRows(cluster.Get(0), 10, 5);
	third.AddRows(cluster.Get(0), 10, 5);
	for (size_t node : {1, 2}) {
		WaitSync(cluster.Get(0), cluster.Get(node), ns1);
		WaitSync(cluster.Get(0), cluster.Get(node), ns2);
	}
	WaitSync(cluster.Get(0), cluster.Get(3), ns1);
	WaitSync(cluster.Get(0), cluster.Get(3), ns3);
}

static void AwaitReplicationSyncsSettle(const ServerControl::Interface::Ptr& node, std::string_view statsType,
										cluster::ReplicationStats& stats) {
	constexpr auto kStep = std::chrono::milliseconds(150);
	constexpr auto kStableFor = std::chrono::milliseconds(1500);
	constexpr auto kTimeout = std::chrono::seconds(40);

	const auto deadline = std::chrono::steady_clock::now() + kTimeout;
	auto onlineSince = std::chrono::steady_clock::now();
	bool allOnline = false;
	const auto replicasAreOnline = [](const cluster::ReplicationStats& stats) {
		return !stats.nodeStats.empty() && std::ranges::all_of(stats.nodeStats, [](const cluster::NodeStats& node) {
			return node.status == cluster::NodeStats::Status::Online && node.syncState == cluster::NodeStats::SyncState::OnlineReplication;
		});
	};
	while (true) {
		stats = node->GetReplicationStats(statsType);
		const auto now = std::chrono::steady_clock::now();
		if (replicasAreOnline(stats)) {
			if (!allOnline) {
				allOnline = true;
				onlineSince = now;
			}
			if (now - onlineSince >= kStableFor) {
				return;
			}
		} else {
			allOnline = false;
		}
		if (now >= deadline) {
			WrSerializer wser;
			stats.GetJSON(wser);
			ASSERT_LT(now, deadline) << "Replicas did not stay in OnlineReplication. " << wser.Slice();
		}
		std::this_thread::sleep_for(kStep);
	}
}

TEST_F(CascadeReplicationApi, CascadeResyncStormAfterNsConfigExpand) {
	// After expanding the cascade ns-list, intermediate node B applies Snapshot from A and emits
	// ResyncNamespaceGeneric events. B->C must not turn each of them into a full resync of all ns.
	constexpr size_t kNewNsCount = 10;
	constexpr unsigned kRowsPerNs = 5;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "CascadeResyncStormAfterNsConfigExpand/node_"));
	const std::string kSeedNs = "ns_seed";

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{1}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, AsyncReplicationConfigTest::NsSet{kSeedNs});

	TestNamespace1 seedNs(cluster.Get(0), kSeedNs);
	seedNs.AddRows(cluster.Get(0), 0, kRowsPerNs);
	WaitSync(cluster.Get(0), cluster.Get(1), kSeedNs);
	WaitSync(cluster.Get(1), cluster.Get(2), kSeedNs);
	ValidateNsList(cluster.Get(1), {kSeedNs});
	ValidateNsList(cluster.Get(2), {kSeedNs});

	AsyncReplicationConfigTest::NsSet allNs{kSeedNs};
	std::vector<std::string> newNsNames;
	newNsNames.reserve(kNewNsCount);
	std::vector<TestNamespace1> newNss;
	newNss.reserve(kNewNsCount);
	for (size_t i = 0; i < kNewNsCount; ++i) {
		newNsNames.emplace_back("ns_new_" + std::to_string(i));
		allNs.emplace(newNsNames.back());
		newNss.emplace_back(cluster.Get(0), newNsNames.back());
		newNss.back().AddRows(cluster.Get(0), 0, kRowsPerNs);
	}
	ValidateNsList(cluster.Get(1), {kSeedNs});
	ValidateNsList(cluster.Get(2), {kSeedNs});

	auto expand = [&](size_t id) {
		auto config = cluster.Get(id)->GetServerConfig(ServerControl::ConfigType::Namespace);
		config.namespaces = allNs;
		cluster.Get(id)->SetReplicationConfig(config);
	};
	expand(1);
	WaitSync(cluster.Get(1), cluster.Get(2), kSeedNs);
	expand(0);

	WaitSync(cluster.Get(0), cluster.Get(1), kSeedNs);
	WaitSync(cluster.Get(1), cluster.Get(2), kSeedNs);
	for (const auto& nsName : newNsNames) {
		WaitSync(cluster.Get(0), cluster.Get(1), nsName);
		WaitSync(cluster.Get(1), cluster.Get(2), nsName);
	}

	std::vector<std::string> expectedAllNs = {kSeedNs};
	expectedAllNs.insert(expectedAllNs.end(), newNsNames.begin(), newNsNames.end());
	ValidateNsList(cluster.Get(0), expectedAllNs);
	ValidateNsList(cluster.Get(1), expectedAllNs);
	ValidateNsList(cluster.Get(2), expectedAllNs);

	cluster::ReplicationStats stats;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationSyncsSettle(cluster.Get(1), cluster::kAsyncReplStatsType, stats));
	const size_t syncs = stats.walSyncs.count + stats.forceSyncs.count;
	const size_t allNsCount = kNewNsCount + 1;
	TEST_COUT << "B->C syncs after expand: wal=" << stats.walSyncs.count << " force=" << stats.forceSyncs.count << " total=" << syncs
			  << " M=" << allNsCount << std::endl;
	EXPECT_LE(syncs, 2 * allNsCount) << "wal=" << stats.walSyncs.count << " force=" << stats.forceSyncs.count << " M=" << allNsCount;
}

static void SetAsyncReplicationRetryInterval(const ServerControl::Interface::Ptr& node, int retrySyncIntervalMSec,
											 int onlineUpdatesDelayMSec = 100) {
	auto config = node->GetServerConfig(ServerControl::ConfigType::Namespace);
	config.retrySyncIntervalMSec = retrySyncIntervalMSec;
	config.onlineUpdatesDelayMSec = onlineUpdatesDelayMSec;
	node->SetReplicationConfig(config);
}

TEST_F(CascadeReplicationApi, CascadeResyncCloseReopenThenCloseKillsOnlineLoop) {
	// Close+Open+Close of X must not kill online replication of sibling Y.
	constexpr unsigned kRowsPerNs = 8;
	constexpr unsigned kYExtraRows = 40;
	constexpr unsigned kXCatchupRows = 5;
	constexpr int kHugeRetrySyncIntervalMSec = 1'000'000;
	constexpr int kSmallOnlineUpdatesDelayMSec = 1;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "CascadeResyncCloseReopenThenCloseKillsOnlineLoop/node_"));
	const std::string kNsX = "ns_x";
	const std::string kNsY = "ns_y";

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, AsyncReplicationConfigTest::NsSet{kNsX, kNsY}, false);
	SetAsyncReplicationRetryInterval(cluster.Get(0), kHugeRetrySyncIntervalMSec, kSmallOnlineUpdatesDelayMSec);

	TestNamespace1 nsX(cluster.Get(0), kNsX);
	TestNamespace1 nsY(cluster.Get(0), kNsY);
	nsX.AddRows(cluster.Get(0), 0, kRowsPerNs);
	nsY.AddRows(cluster.Get(0), 0, kRowsPerNs);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsY);

	std::vector<int> idsXBeforeClose;
	nsX.GetData(cluster.Get(1), idsXBeforeClose);
	ASSERT_EQ(idsXBeforeClose.size(), kRowsPerNs);

	// Close/Open are in-process (RPC CloseNamespace is a no-op).
	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(true));
	cluster.Get(0)->api.SetSchema(kNsX, R"json({"type":"object","properties":{"id":{"type":"integer"},"tm_probe":{"type":"string"}}})json");
	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	nsY.AddRows(cluster.Get(0), kRowsPerNs, kYExtraRows);

	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));

	ValidateNsList(cluster.Get(1), {kNsX, kNsY});
	std::vector<int> idsXFollowerWhileClosed;
	nsX.GetData(cluster.Get(1), idsXFollowerWhileClosed);
	ASSERT_EQ(idsXFollowerWhileClosed, idsXBeforeClose) << "Follower must keep X data from before Close; storage Close is not Drop";

	cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(true));
	nsX.AddRows(cluster.Get(0), kRowsPerNs, kXCatchupRows);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsX));
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));
}

TEST_F(CascadeReplicationApi, CascadeResyncInMemoryCloseReopen) {
	// In-memory Close+Open is a new incarnation (new ns_version / TM token). Follower must replace
	// the old epoch; B->C snapshot syncs stay O(1) per reopen, not O(M).
	constexpr size_t kExtraNsCount = 6;
	constexpr unsigned kRowsPerNs = 6;
	constexpr unsigned kNewIncarnationRows = 4;
	constexpr int kNewIdBase = 10'000;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "CascadeResyncInMemoryCloseReopen/node_"));
	const std::string kNsX = "ns_mem_x";

	AsyncReplicationConfigTest::NsSet allNs{kNsX};
	std::vector<std::string> extraNsNames;
	extraNsNames.reserve(kExtraNsCount);
	for (size_t i = 0; i < kExtraNsCount; ++i) {
		extraNsNames.emplace_back("ns_extra_" + std::to_string(i));
		allNs.emplace(extraNsNames.back());
	}

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{1}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, allNs, false);

	TestNamespace1 nsX(cluster.Get(0), kNsX, TestNamespace1::EnableStorage::No);
	nsX.AddRows(cluster.Get(0), 0, kRowsPerNs);
	for (const auto& name : extraNsNames) {
		TestNamespace1 ns(cluster.Get(0), name);
		ns.AddRows(cluster.Get(0), 0, kRowsPerNs);
	}
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(1), cluster.Get(2), kNsX);
	for (const auto& name : extraNsNames) {
		WaitSync(cluster.Get(0), cluster.Get(1), name);
		WaitSync(cluster.Get(1), cluster.Get(2), name);
	}

	cluster::ReplicationStats statsBefore;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationSyncsSettle(cluster.Get(1), cluster::kAsyncReplStatsType, statsBefore));
	const size_t syncsBefore = statsBefore.walSyncs.count + statsBefore.forceSyncs.count;

	const auto stateBeforeC = cluster.Get(2)->GetState(kNsX);
	ASSERT_TRUE(stateBeforeC.tmStatetoken.has_value());

	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	TestNamespace1 nsXReopened(cluster.Get(0), kNsX, TestNamespace1::EnableStorage::No);
	nsXReopened.AddRows(cluster.Get(0), kNewIdBase, kNewIncarnationRows);

	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(1), cluster.Get(2), kNsX);
	for (const auto& name : extraNsNames) {
		WaitSync(cluster.Get(0), cluster.Get(1), name);
		WaitSync(cluster.Get(1), cluster.Get(2), name);
	}

	const auto stateAfterC = cluster.Get(2)->GetState(kNsX);
	ASSERT_NE(stateAfterC.nsVersion, stateBeforeC.nsVersion) << "In-memory reopen must create a new ns_version";
	ASSERT_NE(stateAfterC.tmStatetoken, stateBeforeC.tmStatetoken) << "In-memory reopen must create a new TM state token";

	cluster::ReplicationStats statsAfter;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationSyncsSettle(cluster.Get(1), cluster::kAsyncReplStatsType, statsAfter));
	const size_t syncsAfter = statsAfter.walSyncs.count + statsAfter.forceSyncs.count;
	const size_t delta = syncsAfter - syncsBefore;
	const size_t allNsCount = kExtraNsCount + 1;
	TEST_COUT << "B->C sync delta after in-memory Close+Open: " << delta << " (before=" << syncsBefore << " after=" << syncsAfter
			  << " wal=" << statsAfter.walSyncs.count << " force=" << statsAfter.forceSyncs.count << " M=" << allNsCount << ")"
			  << std::endl;
	EXPECT_LE(delta, 4) << "in-memory reopen must be O(1) snapshot syncs, not O(M); M=" << allNsCount << " delta=" << delta
						<< " wal=" << statsAfter.walSyncs.count << " force=" << statsAfter.forceSyncs.count;
}

TEST_F(CascadeReplicationApi, CascadeResyncCloseReopenStorm) {
	// K storage-enabled reopens of one ns must not resync all M namespaces on B->C (bound is O(K), not O(K*M)).
	constexpr size_t kSiblingNsCount = 5;
	constexpr unsigned kRowsPerNs = 5;
	constexpr unsigned kCatchupRows = 3;
	constexpr int kReopenCount = 5;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "CascadeResyncCloseReopenStorm/node_"));
	const std::string kNsX = "ns_storm_x";

	AsyncReplicationConfigTest::NsSet allNs{kNsX};
	std::vector<std::string> siblingNsNames;
	siblingNsNames.reserve(kSiblingNsCount);
	for (size_t i = 0; i < kSiblingNsCount; ++i) {
		siblingNsNames.emplace_back("ns_sib_" + std::to_string(i));
		allNs.emplace(siblingNsNames.back());
	}

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}, FollowerConfig{1}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, allNs, false);

	TestNamespace1 nsX(cluster.Get(0), kNsX);
	nsX.AddRows(cluster.Get(0), 0, kRowsPerNs);
	for (const auto& name : siblingNsNames) {
		TestNamespace1 ns(cluster.Get(0), name);
		ns.AddRows(cluster.Get(0), 0, kRowsPerNs);
	}
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(1), cluster.Get(2), kNsX);
	for (const auto& name : siblingNsNames) {
		WaitSync(cluster.Get(0), cluster.Get(1), name);
		WaitSync(cluster.Get(1), cluster.Get(2), name);
	}

	cluster::ReplicationStats statsBefore;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationSyncsSettle(cluster.Get(1), cluster::kAsyncReplStatsType, statsBefore));
	const size_t syncsBefore = statsBefore.walSyncs.count + statsBefore.forceSyncs.count;

	for (int i = 0; i < kReopenCount; ++i) {
		cluster.Get(0)->CloseNamespaceOnServer(kNsX);
		cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(true));
	}
	nsX.AddRows(cluster.Get(0), kRowsPerNs, kCatchupRows);

	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(1), cluster.Get(2), kNsX);
	for (const auto& name : siblingNsNames) {
		WaitSync(cluster.Get(0), cluster.Get(1), name);
		WaitSync(cluster.Get(1), cluster.Get(2), name);
	}

	cluster::ReplicationStats statsAfter;
	ASSERT_NO_FATAL_FAILURE(AwaitReplicationSyncsSettle(cluster.Get(1), cluster::kAsyncReplStatsType, statsAfter));
	const size_t syncsAfter = statsAfter.walSyncs.count + statsAfter.forceSyncs.count;
	const size_t delta = syncsAfter - syncsBefore;
	const size_t allNsCount = kSiblingNsCount + 1;
	TEST_COUT << "B->C sync delta after " << kReopenCount << " reopens: " << delta << " (before=" << syncsBefore << " after=" << syncsAfter
			  << " wal=" << statsAfter.walSyncs.count << " force=" << statsAfter.forceSyncs.count << " M=" << allNsCount << ")"
			  << std::endl;
	EXPECT_LE(delta, 2 * static_cast<size_t>(kReopenCount))
		<< "reopen storm must be O(K) snapshot syncs, not O(K*M); K=" << kReopenCount << " M=" << allNsCount << " delta=" << delta
		<< " wal=" << statsAfter.walSyncs.count << " force=" << statsAfter.forceSyncs.count;
}

static int64_t FillUntilUpdatesDrop(const ServerControl::Interface::Ptr& leader, CascadeReplicationApi::TestNamespace1& nsY, int fromId,
									size_t payloadLen) {
	constexpr unsigned kBatch = 40;
	constexpr int kMaxBatches = 400;
	int64_t drops = 0;
	for (int i = 0; i < kMaxBatches; ++i) {
		nsY.AddRows(leader, fromId + i * static_cast<int>(kBatch), kBatch, payloadLen);
		drops = leader->GetReplicationStats(cluster::kAsyncReplStatsType).updateDrops;
		if (drops > 0) {
			return drops;
		}
	}
	return drops;
}

TEST_F(CascadeReplicationApi, UpdatesDropStorageCloseKeepsFollowerData) {
	// Check that if updates are dropped while the follower is offline, a closed (but not dropped)
	// namespace on the leader does not cause the follower to lose its data after reconnecting.
	constexpr unsigned kRowsX = 12;
	constexpr unsigned kRowsY = 8;
	constexpr size_t kPayloadLen = 10000;
	constexpr size_t kMaxUpdatesSize = 128 * 1024;
	constexpr unsigned kReopenRows = 5;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "UpdatesDropStorageCloseKeepsFollowerData/node_"));
	const std::string kNsX = "ns_x";
	const std::string kNsY = "ns_y";

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, AsyncReplicationConfigTest::NsSet{kNsX, kNsY}, false, kMaxUpdatesSize);
	SetAsyncReplicationRetryInterval(cluster.Get(0), 200, 1);

	TestNamespace1 nsX(cluster.Get(0), kNsX);
	TestNamespace1 nsY(cluster.Get(0), kNsY);
	nsX.AddRows(cluster.Get(0), 0, kRowsX);
	nsY.AddRows(cluster.Get(0), 0, kRowsY);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsY);

	std::vector<int> idsXBefore;
	nsX.GetData(cluster.Get(1), idsXBefore);
	ASSERT_EQ(idsXBefore.size(), kRowsX);

	cluster.ShutdownServer(1);
	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	const auto drops = FillUntilUpdatesDrop(cluster.Get(0), nsY, kRowsY, kPayloadLen);
	ASSERT_GT(drops, 0) << "Overflow must happen while the follower is down";

	cluster.InitServer(1, kBaseDbPath + std::to_string(1), "db", true, false);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));

	ValidateNsList(cluster.Get(1), {kNsX, kNsY});
	std::vector<int> idsXFollower;
	nsX.GetData(cluster.Get(1), idsXFollower);
	ASSERT_EQ(idsXFollower, idsXBefore) << "Storage Close + overflow must keep follower data";

	cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(true));
	nsX.AddRows(cluster.Get(0), kRowsX, kReopenRows);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsX));
}

TEST_F(CascadeReplicationApi, UpdatesDropDropRemovesFollowerGhost) {
	// Check that if updates are dropped while the follower is offline, a dropped namespace
	// on the leader is correctly removed from the follower after reconnecting and resyncing.
	constexpr unsigned kRowsX = 10;
	constexpr unsigned kRowsY = 8;
	constexpr size_t kPayloadLen = 10000;
	constexpr size_t kMaxUpdatesSize = 128 * 1024;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "UpdatesDropDropRemovesFollowerGhost/node_"));
	const std::string kNsX = "ns_x";
	const std::string kNsY = "ns_y";

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, AsyncReplicationConfigTest::NsSet{kNsX, kNsY}, false, kMaxUpdatesSize);
	SetAsyncReplicationRetryInterval(cluster.Get(0), 200, 1);

	TestNamespace1 nsX(cluster.Get(0), kNsX);
	TestNamespace1 nsY(cluster.Get(0), kNsY);
	nsX.AddRows(cluster.Get(0), 0, kRowsX);
	nsY.AddRows(cluster.Get(0), 0, kRowsY);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsY);

	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	nsY.AddRows(cluster.Get(0), kRowsY, 4);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));
	ValidateNsList(cluster.Get(1), {kNsX, kNsY});

	cluster.ShutdownServer(1);
	cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(true));
	auto err = cluster.Get(0)->api.reindexer->DropNamespace(kNsX);
	ASSERT_TRUE(err.ok()) << err.what();
	const auto drops = FillUntilUpdatesDrop(cluster.Get(0), nsY, kRowsY + 4, kPayloadLen);
	ASSERT_GT(drops, 0) << "Overflow must happen while the follower is down";

	cluster.InitServer(1, kBaseDbPath + std::to_string(1), "db", true, false);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));
	ASSERT_NO_FATAL_FAILURE(AwaitNsAbsence(cluster.Get(1), kNsX));
}

TEST_F(CascadeReplicationApi, UpdatesDropInMemoryCloseDropsFollowerNs) {
	// Check that if updates are dropped while the follower is offline, closing an in-memory
	// namespace on the leader correctly drops the follower's copy after reconnecting.
	constexpr unsigned kRowsX = 10;
	constexpr unsigned kRowsY = 8;
	constexpr unsigned kNewRows = 6;
	constexpr int kNewIdBase = 10'000;
	constexpr size_t kPayloadLen = 10000;
	constexpr size_t kMaxUpdatesSize = 128 * 1024;
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "UpdatesDropInMemoryCloseDropsFollowerNs/node_"));
	const std::string kNsX = "ns_mem_x";
	const std::string kNsY = "ns_y";

	std::vector<FollowerConfig> cfg{FollowerConfig{-1}, FollowerConfig{0}};
	auto cluster = CreateConfiguration(cfg, 10, kBaseDbPath, AsyncReplicationConfigTest::NsSet{kNsX, kNsY}, false, kMaxUpdatesSize);
	SetAsyncReplicationRetryInterval(cluster.Get(0), 200, 1);

	TestNamespace1 nsX(cluster.Get(0), kNsX, TestNamespace1::EnableStorage::No);
	TestNamespace1 nsY(cluster.Get(0), kNsY);
	nsX.AddRows(cluster.Get(0), 0, kRowsX);
	nsY.AddRows(cluster.Get(0), 0, kRowsY);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsX);
	WaitSync(cluster.Get(0), cluster.Get(1), kNsY);

	cluster.ShutdownServer(1);
	cluster.Get(0)->CloseNamespaceOnServer(kNsX);
	const auto drops = FillUntilUpdatesDrop(cluster.Get(0), nsY, kRowsY, kPayloadLen);
	ASSERT_GT(drops, 0) << "Overflow must happen while the follower is down";

	cluster.InitServer(1, kBaseDbPath + std::to_string(1), "db", true, false);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsY));
	ASSERT_NO_FATAL_FAILURE(AwaitNsAbsence(cluster.Get(1), kNsX));

	cluster.Get(0)->OpenNamespaceOnServer(kNsX, StorageOpts().Enabled(false));
	cluster.Get(0)->api.DefineNamespaceDataset(kNsX, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});
	nsX.AddRows(cluster.Get(0), kNewIdBase, kNewRows);
	ASSERT_NO_FATAL_FAILURE(WaitSync(cluster.Get(0), cluster.Get(1), kNsX));
}

static void AwaitFollowersState(const ServerControl::Interface::Ptr& node, cluster::NodeStats::Status expectedStatus,
								cluster::NodeStats::SyncState expectedSyncState) {
	constexpr std::chrono::milliseconds step{100};
	std::chrono::milliseconds awaitTime{10000};
	WrSerializer wser;
	while (awaitTime.count() > 0) {
		auto stats = node->GetReplicationStats(cluster::kAsyncReplStatsType);
		wser.Reset();
		stats.GetJSON(wser);
		ASSERT_EQ(stats.nodeStats.size(), 1) << wser.Slice();
		ASSERT_EQ(stats.nodeStats[0].role, cluster::RaftInfo::Role::Follower) << wser.Slice();
		if (stats.nodeStats[0].status == expectedStatus && stats.nodeStats[0].syncState == expectedSyncState) {
			return;
		}

		std::this_thread::sleep_for(step);
		awaitTime -= step;
	}
	ASSERT_TRUE(false) << "Timeout: " << wser.Slice();
}

TEST_F(CascadeReplicationApi, FollowerNetworkAndSyncStatus) {
	// Check if network and sync status of the follower depends on actual follower's state
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "WriteIntoSlaveNsAfterReconfiguration/node_"));
	const unsigned int n = 5;
	const int kServerId = 5;
	const std::string kNs1 = "ns1";
	auto cluster = CreateConfiguration({-1, 0}, kServerId, kBaseDbPath);
	TestNamespace1 testns1(cluster.Get(0), kNs1);
	testns1.AddRows(cluster.Get(0), 0, n);
	WaitSync(cluster.Get(0), cluster.Get(1), kNs1);

	AwaitFollowersState(cluster.Get(0), cluster::NodeStats::Status::Online, cluster::NodeStats::SyncState::OnlineReplication);

	cluster.ShutdownServer(1);
	AwaitFollowersState(cluster.Get(0), cluster::NodeStats::Status::Offline, cluster::NodeStats::SyncState::AwaitingResync);
}

TEST_F(CascadeReplicationApi, ManyLeadersOneFollowerTest) {
	const int kLeadersCount = 5;
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "ManyLeadersOneFollowerTest/node_"));

	std::vector<ServerControl> leaders;
	leaders.reserve(kLeadersCount);
	ServerControl follower;

	std::vector<TestNamespace1> nss;
	nss.reserve(kLeadersCount);

	follower.InitServer(ServerControlConfig(kLeadersCount, ports.defaultRpcPort + kLeadersCount, ports.defaultHttpPort + kLeadersCount,
											kBaseDbPath + std::to_string(kLeadersCount), "db"));
	follower.Get()->MakeFollower();

	for (int serverId = 0; serverId < kLeadersCount; ++serverId) {
		leaders.emplace_back().InitServer(ServerControlConfig(serverId, ports.defaultRpcPort + serverId, ports.defaultHttpPort + serverId,
															  kBaseDbPath + std::to_string(serverId), "db"));

		nss.emplace_back(leaders.back().Get(), "ns_" + std::to_string(serverId));
		nss.back().AddRows(leaders.back().Get(), 0, 10);

		leaders.back().Get()->AddFollower(follower.Get(), std::vector{nss.back().nsName_});

		auto token = randStringAlph(20);
		leaders.back().Get()->UpdateConfigReplTokens(token);
		follower.Get()->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName(nss.back().nsName_), std::move(token)}});
	}

	auto sync = [&] {
		for (int serverId = 0; serverId < kLeadersCount; ++serverId) {
			WaitSync(leaders[serverId].Get(), follower.Get(), nss[serverId].nsName_);
		}
	};

	sync();
	for (int serverId = 0; serverId < kLeadersCount; ++serverId) {
		nss[serverId].AddRows(leaders[serverId].Get(), 10, 20);
	}
	sync();
}

TEST_F(CascadeReplicationApi, DisabledStatementBaseWALDelete) {
	constexpr int kWALStatementItemsCount = 100;
	const std::string nsName = "ns_wal_delete_check";
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "DisabledStatementBaseWALDelete/node_"));

	std::vector<int> clusterConfig = {-1, 0};
	Cluster cluster = CreateConfiguration(clusterConfig, 0, kBaseDbPath);

	auto leader = cluster.Get(0);

	auto err = leader->api.reindexer->OpenNamespace(nsName, StorageOpts{}.Enabled(true));
	ASSERT_TRUE(err.ok()) << err.what();
	leader->api.DefineNamespaceDataset(nsName, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});

	auto makeItemsWithData = [&](int data) {
		for (int id = 0; id < kWALStatementItemsCount; ++id) {
			auto item = leader->api.NewItem(nsName);
			auto err = item.FromJSON(fmt::format("{{\"id\": {}, \"data\": {} }}", id, data));
			ASSERT_TRUE(err.ok()) << err.what();

			leader->api.Upsert(nsName, item);
		}
	};

	makeItemsWithData(0);

	WaitSync(leader, cluster.Get(1), nsName);

	const auto replState = cluster.Get(1)->GetState(nsName);
	ASSERT_EQ(replState.role, ClusterOperationStatus::Role::SimpleReplica);

	cluster.ShutdownServer(1);

	makeItemsWithData(1);

	auto q = Query::FromSQL(fmt::format("DELETE FROM {} WHERE data = 1", nsName));
	leader->api.Delete(q);

	auto getForceSyncsCount = [&] {
		auto res = cluster.Get(0)->api.Select(Query::FromSQL("SELECT * FROM #replicationstats WHERE type = 'async'"));
		gason::JsonParser parser;
		auto root = parser.Parse(res.begin().GetItem().GetJSON());
		return root["force_syncs"]["count"].As<int>();
	};

	int forceSyncsBefore = getForceSyncsCount();

	cluster.InitServer(1, kBaseDbPath + std::to_string(1), "db", true);

	WaitSync(leader, cluster.Get(1), nsName);
	std::this_thread::sleep_for(std::chrono::seconds(1));  // waiting for potential force-sync to complete

	int forceSyncsAfter = getForceSyncsCount();
	ASSERT_EQ(forceSyncsBefore, forceSyncsAfter);
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Warray-bounds"
TEST_F(CascadeReplicationApi, ForceSyncStress) {
	// Check WAL/force sync on multiple rows
	const std::string kBaseDbPath(fs::JoinPath(GetDefaults().baseTestsetDbPath, "ForceSyncStress"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");
#if defined(REINDEX_WITH_ASAN) || defined(REINDEX_WITH_TSAN)
	constexpr int kMaxId = 30000;
	constexpr int kNs1Size = 1000;
	constexpr int kNs2Size = 2000;
	constexpr int kTxSize = 50;
#else	// !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN)
	constexpr int kMaxId = 300000;
	constexpr int kNs1Size = 6000;
	constexpr int kNs2Size = 8000;
	constexpr int kTxSize = 300;
#endif	// !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN)
	std::atomic<bool> done{false};
	constexpr std::string_view kJsonCfgNss = R"=({
		"namespaces": [
		{
			"namespace": "*",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 100000
		},
		{
			"namespace": "ns1",
			"start_copy_policy_tx_size": 10000,
			"copy_policy_multiplier": 5,
			"tx_size_to_always_copy": 1
		}
		],
		"type": "namespaces"
	})=";

	std::vector<int> clusterConfig = {-1, -1};
	auto cluster = CreateConfiguration(clusterConfig, 10, kDbPathMaster);
	auto& follower = cluster.Get(1)->api;
	auto& followerRX = *follower.reindexer;
	auto& leader = *cluster.Get(0)->api.reindexer;
	// Set tx copy policy for the node '2' to 'always copy'
	{
		auto item = follower.NewItem("#config");
		auto err = item.FromJSON(kJsonCfgNss);
		ASSERT_TRUE(err.ok()) << err.what();
		follower.Upsert("#config", item);
	}

	auto addRow = [](client::Reindexer& rx, std::string_view ns, int id) {
		client::Item item = rx.NewItem(ns);
		EXPECT_TRUE(item.Status().ok()) << item.Status().what();
		auto json = fmt::format(R"j({{"id":{},"data":"{}"}})j", id, randStringAlph(32));
		auto err = item.Unsafe(true).FromJSON(json);
		EXPECT_TRUE(err.ok()) << err.what();
		return rx.Upsert(ns, item);
	};

	const std::string nsName1("ns1");
	const std::string nsName2("ns2");
	{
		TestCout() << "Filling namespaces..." << std::endl;
		std::thread th1([&] {
			TestNamespace1 ns1(cluster.Get(0), nsName1);
			for (int i = 0; i < kNs1Size; ++i) {
				auto err = addRow(leader, ns1.nsName_, i);
				ASSERT_TRUE(err.ok()) << err.what();
			}
		});
		std::thread th2([&] {
			TestNamespace1 ns2(cluster.Get(0), nsName2);
			for (int i = 0; i < kNs2Size; ++i) {
				auto err = addRow(leader, ns2.nsName_, i);
				ASSERT_TRUE(err.ok()) << err.what();
			}
		});
		th1.join();
		th2.join();
		TestCout() << "Namespaces are ready..." << std::endl;
	}
	{
		// Create namespaces on the follower
		TestNamespace1 ns11(cluster.Get(1), nsName1);
		TestNamespace1 ns21(cluster.Get(1), nsName2);
	}

	auto createTx = [](client::Reindexer& rx, std::string_view ns, int from, int to) {
		auto tx = rx.NewTransaction(ns);
		if (!tx.Status().ok()) {
			return tx;
		}
		for (int id = from; id < to; ++id) {
			client::Item item = tx.NewItem();
			auto err = item.FromJSON(fmt::format(R"j({{"id":{},"data":"{}"}})j", id, randStringAlph(32)));
			EXPECT_TRUE(err.ok()) << err.what();
			err = tx.Upsert(std::move(item));
			EXPECT_TRUE(err.ok()) << err.what();
		}
		return tx;
	};
	auto insertionThreadFuncT1 = [&](std::string_view ns) {
		Error err;
		int counter = 0;
		while (err.ok()) {
			err = addRow(followerRX, ns, rand() % kMaxId);
			std::this_thread::yield();
		}
		ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
		TestCout() << fmt::format("insertionThreadFuncT1 done with error: '{}'. Counter: {}", err.what(), counter) << std::endl;
	};
	auto insertionThreadFuncT2 = [&](std::string_view ns) {
		Error err;
		int counter = 0;
		while (err.ok()) {
			int v = rand() % 200;
			err = followerRX.PutMeta(ns, "meta" + std::to_string(v), randStringAlph(12));
			++counter;
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
		ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
		TestCout() << fmt::format("insertionThreadFuncT2 done. Counter: {}", counter) << std::endl;
	};
	auto txThreadFuncT1 = [&](std::string_view ns) {
		Error err;
		int counter = 0;
		while (err.ok()) {
			auto from = rand() % kMaxId;
			auto tx = createTx(followerRX, ns, from, from + kTxSize);
			err = tx.Status();
			if (err.ok()) {
				client::QueryResults qr;
				err = followerRX.CommitTransaction(tx, qr);
				++counter;
				std::this_thread::sleep_for(std::chrono::milliseconds(5));
			}
		}
		ASSERT_EQ(err.code(), errWrongReplicationData) << err.what();
		TestCout() << fmt::format("txThreadFuncT1 done with error: '{}'. Counter: {}", err.what(), counter) << std::endl;
	};
	auto selectionThreadFuncT1 = [&]() {
		int counter = 0;
		while (!done.load()) {
			auto limit = rand() % 500;
			auto from = rand() % kMaxId;
			client::QueryResults qr = follower.Select(
				Query(nsName1).Limit(limit).Where("id", counter % 2 ? CondGt : CondLe, from).InnerJoin(Query(nsName2), "id", CondEq, "id"));
			++counter;
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		TestCout() << fmt::format("selectionThreadFuncT1 done. Counter: {}", counter) << std::endl;
	};
	auto selectionThreadFuncT2 = [&]() {
		int counter = 0;
		while (!done.load()) {
			auto limit = rand() % 100;
			auto from = rand() % kMaxId;
			client::QueryResults qr = follower.Select(
				Query(nsName2).Limit(limit).Where("id", counter % 2 ? CondGt : CondLe, from).InnerJoin(Query(nsName1), "id", CondEq, "id"));
			++counter;
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		TestCout() << fmt::format("selectionThreadFuncT1 done. Counter: {}", counter) << std::endl;
	};
	auto selectionThreadFuncT3 = [&](std::string_view ns) {
		int counter = 0;
		while (!done.load()) {
			int v = rand() % 200;
			std::string data;
			auto err = followerRX.GetMeta(ns, "meta" + std::to_string(v), data);
			ASSERT_TRUE(err.ok()) << err.what();
			++counter;
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		TestCout() << fmt::format("selectionThreadFuncT3 done. Counter: {}", counter) << std::endl;
	};

	std::vector<std::thread> insertionThreads;
	std::vector<std::thread> selectionThreads;

	TestCout() << "Starting insertion threads..." << std::endl;
	insertionThreads.emplace_back(insertionThreadFuncT1, nsName1);
	insertionThreads.emplace_back(insertionThreadFuncT1, nsName2);
	insertionThreads.emplace_back(insertionThreadFuncT1, nsName1);
	insertionThreads.emplace_back(insertionThreadFuncT1, nsName2);
	insertionThreads.emplace_back(txThreadFuncT1, nsName1);
	insertionThreads.emplace_back(txThreadFuncT1, nsName2);
	insertionThreads.emplace_back(insertionThreadFuncT2, nsName1);
	insertionThreads.emplace_back(insertionThreadFuncT2, nsName2);

	std::this_thread::sleep_for(std::chrono::seconds(5));

	TestCout() << "Starting selection threads..." << std::endl;
	selectionThreads.emplace_back(selectionThreadFuncT1);
	selectionThreads.emplace_back(selectionThreadFuncT2);
	selectionThreads.emplace_back(selectionThreadFuncT3, nsName1);
	selectionThreads.emplace_back(selectionThreadFuncT3, nsName2);
	std::this_thread::sleep_for(std::chrono::seconds(5));

	TestCout() << "Switching to follower..." << std::endl;

	cluster.Get(1)->MakeFollower();
	cluster.Get(0)->MakeLeader();
	cluster.Get(0)->AddFollower(cluster.Get(1));

	TestCout() << "Joining insertion threads..." << std::endl;
	for (auto& th : insertionThreads) {
		th.join();
	}
	TestCout() << "Awaiting sync for ns1..." << std::endl;
	WaitSync(cluster.Get(0), cluster.Get(1), nsName1);
	TestCout() << "Awaiting sync for ns2..." << std::endl;
	WaitSync(cluster.Get(0), cluster.Get(1), nsName2);
	TestCout() << "Joining selection threads..." << std::endl;
	done = true;
	for (auto& th : selectionThreads) {
		th.join();
	}
	TestCout() << "Checking select..." << std::endl;
	{
		auto limit = rand() % 500;
		client::QueryResults qr =
			follower.Select(Query(nsName1).Limit(limit).Where("id", CondGt, 999).InnerJoin(Query(nsName2), "id", CondEq, "id"));
	}
	TestCout() << "Done!" << std::endl;
}
#pragma GCC diagnostic pop

TEST_F(CascadeReplicationApi, ReplTokensNegativeTest) {
	const auto& ports = GetDefaults();
	const std::string kBaseDbPath(fs::JoinPath(ports.baseTestsetDbPath, "ReplTokensNegativeTest"));

	ServerControl leaderSc, followerSc, follower2Sc;
	leaderSc.InitServer(ServerControlConfig(0, ports.defaultRpcPort, ports.defaultHttpPort, kBaseDbPath + "/leader", "db"));
	followerSc.InitServer(ServerControlConfig(1, ports.defaultRpcPort + 1, ports.defaultHttpPort + 1, kBaseDbPath + "/follower", "db"));

	auto leader = leaderSc.Get();
	auto follower = followerSc.Get();
	leader->MakeLeader();
	follower->MakeFollower();
	leader->AddFollower(follower);

	TestNamespace1 ns1(leader, "ns1");
	ns1.AddRows(leader, 0, 100);

	WaitSync(leader, follower, ns1.nsName_);

	ASSERT_NO_FATAL_FAILURE(follower->SetTxAlwaysCopySize(1, ns1.nsName_));

	auto leaderToken = randStringAlph(20);
	auto wrongLeaderToken = randStringAlph(20);
	UpdateReplicationConfigs(leader, leaderToken, {});
	UpdateReplicationConfigs(follower, {}, wrongLeaderToken);

	ASSERT_NO_FATAL_FAILURE(ns1.AddRowsTx(leader, 100000, 1, 0));
	ns1.AddRows(leader, 100, 100);

	const auto deadlineCount = 10;
	int count = 0;
	while (true) {
		client::QueryResults qr;
		leader->api.Select(Query(kReplicationStatsNamespace).Where("type", CondEq, "async"), qr);

		WrSerializer ser;
		auto err = qr.begin().GetJSON(ser);
		ASSERT_TRUE(err.ok());

		gason::JsonParser parser;
		auto replStatsJson = parser.Parse(ser.Slice());
		auto nodesStats = replStatsJson["nodes"];
		auto it = std::find_if(begin(nodesStats), end(nodesStats), [&follower](const auto& node) {
			using cmpT = bool (*)(const DSN&, const DSN&) noexcept;
			cmpT compare = WithSecurity() ? cmpT(&RelaxCompare) : cmpT(&Compare);
			return compare(DSN(node["dsn"].template As<std::string>()), follower->kRPCDsn);
		});

		ASSERT_NE(it, end(nodesStats));
		auto lastErrorCode = (*it)["last_error"]["code"].As<int>();
		if (lastErrorCode == 0) {
			ASSERT_TRUE(count < deadlineCount)
				<< "The time limit for an error to occur after applying the new replication config has been exceeded.";
			count++;
			std::this_thread::sleep_for(std::chrono::milliseconds(500));
			continue;
		}
		ASSERT_EQ(lastErrorCode, errReplParams);
		auto errMsg = (*it)["last_error"]["message"].As<std::string>();
		ASSERT_TRUE(errMsg.starts_with("Different replication tokens on leader and follower for namespace 'ns1'.")) << errMsg;
		ASSERT_EQ(follower->api.Select(Query(ns1.nsName_)).Count(), 100);
		break;
	}
	follower->UpdateConfigReplTokens(NsNamesHashMapT<std::string>{{NamespaceName(ns1.nsName_), leaderToken}});

	ns1.AddRows(leader, 200, 100);
	WaitSync(leader, follower, ns1.nsName_);
}

namespace sq8_test {

template <VectorMetric Metric>
void ReplWithQuantizationTestBody(auto& api, TestSyncType sync) {
	constexpr static auto kNsName = "hnsw_quantization_repl_test_ns";

	const std::string kBaseDbPath(fs::JoinPath(api.GetDefaults().baseTestsetDbPath, "QuantizationWithReplication"));
	const std::string kDbPathMaster(kBaseDbPath + "/test_");

	std::vector<int> clusterConfig = {-1, 0};
	auto cluster = api.CreateConfiguration(clusterConfig, 10, kDbPathMaster);

	auto& leader = cluster.Get(0)->api;

	std::ignore = InitNsAndIndexes<Metric>(
		leader, kNsName, kHNSWInitSize / 2,
		hnswlib::QuantizationConfig{
			.quantile = kQuantile, .sampleSize = kHNSWInitSize / 2, .quantizationThreshold = kHNSWInitSize - kInitEmptyItemsNum});

	api.WaitSync(cluster.Get(0), cluster.Get(1), kNsName);

	ASSERT_FALSE(GetQuantizationStatus(leader, kNsName));
	ASSERT_FALSE(GetQuantizationStatus(cluster.Get(1)->api, kNsName));

	if (sync != TestSyncType::Online) {
		if (sync == TestSyncType::Force) {
			cluster.Get(0)->SetWALSize(kHNSWInitSize / 3, kNsName);
		}
		cluster.ShutdownServer(1);
	}
	for (size_t i = kHNSWInitSize / 2; i < kHNSWInitSize; ++i) {
		auto item = newItemWithVectors(leader, kNsName, i);
		leader.Upsert(kNsName, item);
	}

	WaitQuantization(leader, kNsName);
	TEST_COUT << fmt::format("Leader quantized\n");

	if (sync != TestSyncType::Online) {
		cluster.InitServer(1, kDbPathMaster + std::to_string(1), "db", true);
		// maybe can blink
		ASSERT_FALSE(GetQuantizationStatus(cluster.Get(1)->api, kNsName));
	}

	api.WaitSync(cluster.Get(0), cluster.Get(1), kNsName);

	WaitQuantization(cluster.Get(1)->api, kNsName);
	TEST_COUT << fmt::format("Follower quantized\n");

	size_t emptyCnt = 0;
	for (size_t i = kHNSWInitSize; i < 2 * kHNSWInitSize; ++i) {
		const bool empty = rand() % 10 == 0 && emptyCnt++ < size_t(0.2 * kHNSWInitSize);
		auto item = empty ? newItemWithoutVectors(leader, kNsName, i) : newItemWithVectors(leader, kNsName, i);
		leader.Upsert(kNsName, item);
	}

	api.WaitSync(cluster.Get(0), cluster.Get(1), kNsName);

	// Non-release config (K=10, ~900 20-d vectors): SQ8 costs InnerProduct much more recall than L2/Cosine and CI has seen
	// a 0.105 gap, so 0.15 is headroom over that tail. Release keeps the default 0.05.
	constexpr float kRecallDiff = kIsRelease ? 0.05f : 0.15f;
	CheckRecallRate(leader, kNsName, MakeQueryPoints(), 0.02 * kHNSWInitSize, 0.1 * kHNSWInitSize, 0.8f, kRecallDiff);
	CheckRecallRate(cluster.Get(1)->api, kNsName, MakeQueryPoints(), 0.02 * kHNSWInitSize, 0.1 * kHNSWInitSize, 0.8f, kRecallDiff);
}

TEST_P(Sq8CascadeReplicationApi, QuantizationTest) {
	switch (VectorMetric(std::rand() % 3)) {
		case VectorMetric::L2:
			TEST_COUT << "Chosen L2-metric\n";
			return ReplWithQuantizationTestBody<VectorMetric::L2>(*this, GetParam());
		case VectorMetric::InnerProduct:
			TEST_COUT << "Chosen InnerProduct-metric\n";
			return ReplWithQuantizationTestBody<VectorMetric::InnerProduct>(*this, GetParam());
		case VectorMetric::Cosine:
			TEST_COUT << "Chosen Cosine-metric\n";
			return ReplWithQuantizationTestBody<VectorMetric::Cosine>(*this, GetParam());
		default:
			assert(false);
			std::abort();
	}
}

INSTANTIATE_TEST_SUITE_P(, Sq8CascadeReplicationApi, ::testing::Values(TestSyncType::Online, TestSyncType::WAL, TestSyncType::Force),
						 [](const auto& info) {
							 switch (info.param) {
								 case TestSyncType::Online:
									 return "Online";
								 case TestSyncType::WAL:
									 return "WAL";
								 case TestSyncType::Force:
									 return "Force";
								 default:
									 assert(false);
									 std::abort();
							 }
						 });
}  // namespace sq8_test

}  // namespace reindexer_tests
