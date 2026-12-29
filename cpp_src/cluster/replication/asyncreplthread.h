#pragma once

#include "replicationthread.h"
#include "sharedsyncstate.h"

namespace reindexer::cluster {

class [[nodiscard]] AsyncThreadParam {
public:
	using NodeConfig = AsyncReplNodeConfig;

	AsyncThreadParam(const std::vector<AsyncReplNodeConfig>* n, SharedSyncState& syncState);
	AsyncThreadParam(AsyncThreadParam&& o) = default;
	AsyncThreadParam(const AsyncThreadParam& o) = default;

	uint64_t LeadershipEpoch() const noexcept { return syncState_.LeadershipEpoch(); }
	ReplPermission GetReplPermission() const noexcept;
	void AddReplPermissionObserver(const void* key, std::function<void()> observer) {
		syncState_.AddReplPermissionObserver(key, std::move(observer));
	}
	void RemoveReplPermissionObserver(const void* key) noexcept { syncState_.RemoveReplPermissionObserver(key); }
	bool IsNamespaceInConfig(size_t nodeId, const NamespaceName& ns) const noexcept { return (*nodes_)[nodeId].Namespaces()->IsInList(ns); }
	bool IsNamespaceInConfig(size_t nodeId, std::string_view ns) const noexcept { return (*nodes_)[nodeId].Namespaces()->IsInList(ns); }
	void OnNodeBecameUnsynchonized(uint32_t) const noexcept {}
	void OnAllUpdatesReplicated(uint32_t, int64_t) const noexcept {}
	void OnUpdateSucceed(uint32_t, int64_t) const noexcept {}
	void OnUpdateReplicationFailure(uint64_t) const noexcept {}

private:
	const std::vector<AsyncReplNodeConfig>* nodes_;
	SharedSyncState& syncState_;
};

using AsyncReplThread = ReplThread<AsyncThreadParam>;

}  // namespace reindexer::cluster
