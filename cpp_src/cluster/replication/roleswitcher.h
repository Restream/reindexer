#pragma once

#include <chrono>
#include <optional>
#include "client/cororeindexer.h"
#include "cluster/stats/relicationstatscollector.h"
#include "cluster/stats/synchronizationlist.h"
#include "coroutine/channel.h"
#include "leadersyncer.h"
#include "sharedsyncstate.h"
#include "terminationcontext.h"
#include "updatesqueuepair.h"

namespace reindexer {

class ReindexerImpl;
struct ClusterRoleStatus;
struct AsyncReplConfigSource;

namespace cluster {

class Logger;

class [[nodiscard]] RoleSwitcher {
public:
	struct [[nodiscard]] Config {
		bool enableCompression = false;
		int clusterId = 0;
		int serverId = -1;
		NsNamesHashSetT namespaces;
		std::chrono::milliseconds netTimeout;
		int64_t maxWALDepthOnForceSync = -1;
		int syncThreads = -1;
		int maxConcurrentSnapshotsPerNode = -1;
	};

	RoleSwitcher(UpdatesQueuePair<updates::UpdateRecord>&, SharedSyncState&, SynchronizationList&, ReindexerImpl&,
				 const ReplicationStatsCollector&, const Logger&);

	void Run(std::vector<DSN>&& dsns, RoleSwitcher::Config&& cfg);
	void OnRoleChanged(RaftInfo::Role role, int leaderId) noexcept;
	void RequestElectionsRestart(uint64_t epoch, std::atomic<bool>& restartElections) noexcept;
	void SetTerminationFlag(bool val) noexcept;

private:
	struct [[nodiscard]] Node {
		DSN dsn;
		client::CoroReindexer client;
	};

	static constexpr std::string_view logModuleName() noexcept { return std::string_view("roleswitcher"); }
	void await();
	void notify();
	void terminate();
	void handleRoleSwitch();
	template <typename ContainerT>
	void switchNamespaces(RaftInfo::Role role, ClusterRoleStatus status, const ContainerT& namespaces) noexcept;
	void handleInitialSync(RoleState state);
	void initialLeadersSync(uint64_t epoch);
	void checkLeader(uint64_t epoch) const;
	auto registerSyncer(LeaderSyncer& syncer, uint64_t epoch);
	std::optional<AsyncReplConfigSource> getNewestAsyncReplConfig();
	void applyNewestAsyncReplConfig(const AsyncReplConfigSource& newest, uint64_t epoch) noexcept;
	Error awaitRoleSwitchForNamespace(client::CoroReindexer& client, const NamespaceName& nsName, ReplicationStateV2& st);
	Error getNodesListForNs(const NamespaceName& nsName, uint64_t epoch, elist<reindexer::cluster::LeaderSyncQueue::Entry>& syncQueue);
	NsNamesHashSetT collectNsNames();
	template <typename RxT>
	Error appendNsNamesFrom(RxT& rx, NsNamesHashSetT& set);
	void connectNodes();
	void disconnectNodes();
	size_t getConsensusCnt() const noexcept { return GetConsensusForN(nodes_.size() + 1); }
	bool isTerminated() const noexcept { return !awaitCh_.opened(); }

	std::vector<Node> nodes_;
	net::ev::dynamic_loop loop_;
	UpdatesQueuePair<updates::UpdateRecord>& updatesQueue_;
	SharedSyncState& sharedSyncState_;
	ReindexerImpl& thisNode_;
	ReplicationStatsCollector statsCollector_;
	steady_clock_w::time_point roleSwitchTm_;
	coroutine::channel<bool> awaitCh_;
	net::ev::timer leaderResyncTimer_;
	coroutine::wait_group leaderResyncWg_;
	net::ev::async roleSwitchAsync_;
	std::atomic<bool> terminate_ = {false};
	const TerminationContext terminateCtx_{terminate_};
	const RdxContext ctx_{RdxContext().WithCancelCtx(terminateCtx_)};
	SynchronizationList& syncList_;
	std::vector<int64_t> synchronizedNodes_;
	Config cfg_;

	mutex mtx_;
	LeaderSyncer* syncer_ RX_GUARDED_BY(mtx_) = nullptr;
	const Logger& log_;
};

}  // namespace cluster
}  // namespace reindexer
