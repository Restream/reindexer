#include "clusterreplthread.h"

namespace reindexer::cluster {

ClusterThreadParam::ClusterThreadParam(const NsNamesHashSetT* namespaces, SharedSyncState& st, SynchronizationList& syncList,
									   std::function<void(uint64_t)> cb)
	: namespaces_(namespaces), sharedSyncState_(st), requestElectionsRestartCb_(std::move(cb)), syncList_(syncList) {
	assert(namespaces_);
}

ReplPermission ClusterThreadParam::GetReplPermission() const noexcept { return sharedSyncState_.GetRaftReplPermission(); }

Error ClusterThreadParam::CheckAsyncReplConfigAccepted() const noexcept {
	const auto rejected = sharedSyncState_.GetRejectedAsyncReplConfig();
	return rejected.has_value() ? rejected->CauseWithContext() : Error();
}

}  // namespace reindexer::cluster
