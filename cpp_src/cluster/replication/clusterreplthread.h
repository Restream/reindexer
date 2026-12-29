#pragma once

#include "cluster/stats/synchronizationlist.h"
#include "replicationthread.h"
#include "sharedsyncstate.h"

namespace reindexer::cluster {

class [[nodiscard]] ClusterThreadParam {
public:
	using NodeConfig = ClusterNodeConfig;

	ClusterThreadParam(const NsNamesHashSetT* namespaces, SharedSyncState& st, SynchronizationList& syncList,
					   std::function<void(uint64_t)> cb);

	uint64_t LeadershipEpoch() const noexcept { return sharedSyncState_.LeadershipEpoch(); }
	ReplPermission GetReplPermission() const noexcept;
	void AddReplPermissionObserver(const void* key, std::function<void()> observer) {
		sharedSyncState_.AddReplPermissionObserver(key, std::move(observer));
	}
	void RemoveReplPermissionObserver(const void* key) noexcept { sharedSyncState_.RemoveReplPermissionObserver(key); }
	bool IsNamespaceInConfig(size_t, const NamespaceName& ns) const noexcept {
		return namespaces_->empty() || (namespaces_->find(ns) != namespaces_->end());
	}
	bool IsNamespaceInConfig(size_t, std::string_view ns) const noexcept {
		return namespaces_->empty() || (namespaces_->find(ns) != namespaces_->end());
	}
	void OnNodeBecameUnsynchonized(uint32_t nodeId) { syncList_.MarkUnsynchonized(nodeId); }
	void OnAllUpdatesReplicated(uint32_t nodeId, int64_t lastUpdateID) { syncList_.MarkSynchronized(nodeId, lastUpdateID); }
	void OnUpdateSucceed(uint32_t nodeId, int64_t lastUpdateID) { syncList_.MarkSynchronized(nodeId, lastUpdateID); }
	void OnUpdateReplicationFailure(uint64_t epoch) const { requestElectionsRestartCb_(epoch); }
	Error CheckAsyncReplConfigAccepted() const noexcept;

private:
	const NsNamesHashSetT* namespaces_;
	SharedSyncState& sharedSyncState_;
	std::function<void(uint64_t)> requestElectionsRestartCb_;
	SynchronizationList& syncList_;
};

using ClusterReplThread = ReplThread<ClusterThreadParam>;

}  // namespace reindexer::cluster
