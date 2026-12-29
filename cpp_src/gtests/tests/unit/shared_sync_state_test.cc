#include <tuple>
#include "cluster/consts.h"
#include "cluster/replication/sharedsyncstate.h"
#include "gtest/gtest.h"
#include "tools/errors.h"

namespace reindexer_tests {

using namespace reindexer;

TEST(SharedSyncState, AwaitAsyncReplicationPermission) {
	// The node of the RAFT cluster replicates asynchronously, only being the leader, which has the newest config of the cluster.
	using cluster::RaftInfo;
	const auto expectAllowed = [](const cluster::SharedSyncState& state) {
		const auto err = state.GetAsyncReplPermission().error;
		EXPECT_TRUE(err.ok()) << err.what();
	};
	const auto expectForbidden = [](const cluster::SharedSyncState& state, std::string_view reason) {
		const auto err = state.GetAsyncReplPermission().error;
		EXPECT_NE(err.whatStr().find(reason), std::string::npos) << err.what();
	};
	const auto switchRole = [](cluster::SharedSyncState& state, RaftInfo::Role role) {
		std::ignore = state.SetRole(RaftInfo{.role = role});
		const auto target = state.GetRolesPair().second;
		EXPECT_EQ(state.TryTransitRole(target), target);
		return target.epoch;
	};

	expectAllowed(cluster::SharedSyncState());

	cluster::SharedSyncState state;
	size_t notifications = 0;
	state.AddReplPermissionObserver(&notifications, [&notifications] { ++notifications; });
	const auto expectChanges = [&state, &notifications](size_t signals, uint64_t epoch) {
		EXPECT_EQ(notifications, signals);
		EXPECT_EQ(state.LeadershipEpoch(), epoch);
		EXPECT_EQ(state.GetRaftReplPermission().epoch, epoch);
		EXPECT_EQ(state.GetAsyncReplPermission().epoch, epoch);
		notifications = 0;
	};

	const auto epoch = state.LeadershipEpoch();
	EXPECT_FALSE(state.GetRaftReplPermission().error.ok());
	cluster::ClusterConfigData raftConfig;
	raftConfig.nodes.resize(cluster::kMinClusterSize);
	state.Configure(raftConfig);
	expectForbidden(state, "has role 'none'");
	expectChanges(1, epoch);
	state.Reset();
	expectForbidden(state, "has role 'none'");
	switchRole(state, RaftInfo::Role::Candidate);
	expectForbidden(state, "roles 'candidate:candidate'");
	EXPECT_TRUE(state.SetRole(RaftInfo{.role = RaftInfo::Role::Leader}));
	expectForbidden(state, "roles 'candidate:leader'");
	EXPECT_EQ(switchRole(state, RaftInfo::Role::Leader), epoch);
	expectForbidden(state, "Initial sync of the RAFT leader is not done yet");
	expectChanges(0, epoch);

	// Only RAFT becomes ready while the async config is rejected.
	state.SetRejectedAsyncReplConfig({.sourceId = 1, .cause = Error(errParams, "rejected config")}, epoch);
	EXPECT_TRUE(state.MarkSynchronized(epoch));
	EXPECT_TRUE(state.GetRaftReplPermission().error.ok());
	expectForbidden(state, "is not applied: rejected config");
	expectChanges(1, epoch);

	// Losing leadership advances the shared epoch even while async replication is suspended.
	EXPECT_TRUE(state.SetRole(RaftInfo{.role = RaftInfo::Role::Follower}));
	expectForbidden(state, "roles 'leader:follower'");
	EXPECT_FALSE(state.GetRaftReplPermission().error.ok());
	expectChanges(1, epoch + 1);
	switchRole(state, RaftInfo::Role::Follower);
	expectForbidden(state, "roles 'follower:follower'");
	const auto nextEpoch = switchRole(state, RaftInfo::Role::Leader);
	EXPECT_EQ(nextEpoch, epoch + 1);
	EXPECT_FALSE(state.GetRejectedAsyncReplConfig());
	expectForbidden(state, "Initial sync of the RAFT leader is not done yet");
	expectChanges(0, nextEpoch);

	state.SetRejectedAsyncReplConfig({.sourceId = 2, .cause = Error(errParams, "rejected config")}, nextEpoch);
	EXPECT_TRUE(state.MarkSynchronized(nextEpoch));
	state.ResetRejectedAsyncReplConfig(epoch);
	expectForbidden(state, "is not applied: rejected config");
	expectChanges(1, nextEpoch);
	state.ResetRejectedAsyncReplConfig(nextEpoch);
	expectAllowed(state);
	expectChanges(1, nextEpoch);
	state.SetRejectedAsyncReplConfig({.sourceId = 1, .cause = Error(errParams, "stale rejection")}, epoch);
	expectAllowed(state);
	expectChanges(0, nextEpoch);

	state.SetTerminated();
	expectForbidden(state, "has role 'none'");
	EXPECT_FALSE(state.GetRaftReplPermission().error.ok());
	expectChanges(1, nextEpoch + 1);
	state.Reset();
	const auto restartedEpoch = switchRole(state, RaftInfo::Role::Leader);
	EXPECT_EQ(restartedEpoch, nextEpoch + 1);
	EXPECT_FALSE(state.MarkSynchronized(nextEpoch));
	expectChanges(0, restartedEpoch);
	EXPECT_TRUE(state.MarkSynchronized(restartedEpoch));
	expectAllowed(state);
	expectChanges(1, restartedEpoch);
	state.SetTerminated();
	expectChanges(1, restartedEpoch + 1);

	state.RemoveReplPermissionObserver(&notifications);
	state.Configure(cluster::ClusterConfigData());
	expectAllowed(state);
	expectChanges(0, restartedEpoch + 1);
}

TEST(SharedSyncState, LeadershipEpoch) {
	using cluster::RaftInfo;
	const NamespaceName x("x"), y("y");
	cluster::SharedSyncState state;
	cluster::ClusterConfigData config;
	config.nodes.resize(cluster::kMinClusterSize);
	config.namespaces.emplace(x);
	config.namespaces.emplace(y);
	state.Configure(config);
	state.Reset();
	EXPECT_TRUE(state.IsInitialSyncDone(NamespaceName("local")));
	const RaftInfo leader{.leaderId = 1, .role = RaftInfo::Role::Leader};
	ASSERT_TRUE(state.SetRole(leader));
	auto current = state.GetRolesPair().second;
	ASSERT_EQ(state.TryTransitRole(current), current);
	ASSERT_TRUE(state.MarkSynchronized(x, current.epoch));
	EXPECT_TRUE(state.IsInitialSyncDone(x));
	EXPECT_FALSE(state.IsInitialSyncDone(y));
	EXPECT_FALSE(state.IsInitialSyncDone());
	EXPECT_FALSE(state.GetRaftReplPermission().error.ok());

	// Skip application of Candidate both before and after the global sync.
	for (int i = 0; i < 2; ++i) {
		EXPECT_FALSE(state.SetRole(leader));
		EXPECT_EQ(state.TryTransitRole(current), current);
		EXPECT_TRUE(state.IsInitialSyncDone(x));
		ASSERT_TRUE(state.SetRole({.role = RaftInfo::Role::Candidate}));
		EXPECT_FALSE(state.IsInitialSyncDone(x));
		EXPECT_FALSE(state.GetRaftReplPermission().error.ok());
		EXPECT_FALSE(state.GetAsyncReplPermission().error.ok());
		ASSERT_TRUE(state.SetRole(leader));
		const auto target = state.GetRolesPair().second;
		EXPECT_EQ(target.epoch, current.epoch + 1);
		EXPECT_EQ(state.TryTransitRole(current), target);
		EXPECT_EQ(state.GetRolesPair().first, current);
		EXPECT_FALSE(state.MarkSynchronized(x, target.epoch));
		EXPECT_FALSE(state.MarkSynchronized(target.epoch));
		EXPECT_FALSE(state.IsInitialSyncDone(x));
		EXPECT_FALSE(state.IsInitialSyncDone());
		const auto err = state.GetAsyncReplPermission().error;
		EXPECT_NE(err.whatStr().find("Waiting for leadership epoch"), std::string::npos) << err.what();

		ASSERT_EQ(state.TryTransitRole(target), target);
		EXPECT_FALSE(state.MarkSynchronized(x, current.epoch));
		EXPECT_FALSE(state.MarkSynchronized(current.epoch));
		EXPECT_FALSE(state.IsInitialSyncDone(x));
		EXPECT_FALSE(state.GetRaftReplPermission().error.ok());
		EXPECT_FALSE(state.GetAsyncReplPermission().error.ok());
		ASSERT_TRUE(state.MarkSynchronized(target.epoch));
		EXPECT_TRUE(state.IsInitialSyncDone(y));
		EXPECT_TRUE(state.GetRaftReplPermission().error.ok());
		EXPECT_TRUE(state.GetAsyncReplPermission().error.ok());
		current = target;
	}
	ASSERT_TRUE(state.SetRole({.leaderId = 2, .role = RaftInfo::Role::Leader}));
	EXPECT_EQ(state.LeadershipEpoch(), current.epoch + 1);
	EXPECT_FALSE(state.IsInitialSyncDone());
}

}  // namespace reindexer_tests
