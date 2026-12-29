#include "asyncreplthread.h"

namespace reindexer::cluster {

AsyncThreadParam::AsyncThreadParam(const std::vector<AsyncReplNodeConfig>* n, SharedSyncState& syncState)
	: nodes_(n), syncState_(syncState) {
	assert(nodes_);
}

ReplPermission AsyncThreadParam::GetReplPermission() const noexcept { return syncState_.GetAsyncReplPermission(); }

}  // namespace reindexer::cluster
