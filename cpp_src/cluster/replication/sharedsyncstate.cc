#include "sharedsyncstate.h"
#include "estl/lock.h"
#include "tools/catch_and_return.h"

namespace reindexer::cluster {

template <typename F>
void SharedSyncState::modify(F&& modifier) noexcept {
	bool permissionChanged = false;
	{
		lock_guard lck(mtx_);
		const bool wasReady = isRaftReady();
		const bool wasAsyncAllowed = isAsyncReplAllowed(wasReady);
		modifier();
		const bool ready = isRaftReady();
		permissionChanged = wasReady != ready || wasAsyncAllowed != isAsyncReplAllowed(ready);
	}
	cond_.notify_all();
	if (permissionChanged) {
		replPermissionObservers_.Notify();
	}
}

bool SharedSyncState::ExcludeSynchronizedNamespacesFrom(ContainerT& namespaces, uint64_t epoch) const {
	shared_lock lck(mtx_);
	if (!isLeader(epoch)) {
		return false;
	}
	for (const auto& ns : synchronized_) {
		namespaces.erase(ns);
	}
	return true;
}

bool SharedSyncState::MarkSynchronized(NamespaceName name, uint64_t epoch) {
	assertrx_dbg(!name.empty());
	unique_lock lck(mtx_);
	if (!isLeader(epoch)) {
		return false;
	}
	if (synchronized_.emplace(std::move(name)).second) {
		lck.unlock();
		cond_.notify_all();
	}
	return true;
}

bool SharedSyncState::MarkSynchronized(uint64_t epoch) noexcept {
	bool accepted = false;
	modify([&]() RX_REQUIRES(mtx_) {
		if (isLeader(epoch)) {
			initialSyncDone_ = true;
			accepted = true;
		}
	});
	return accepted;
}

void SharedSyncState::Configure(const ClusterConfigData& config) {
	ContainerT requireSynchronization = config.namespaces;
	modify([&]() RX_REQUIRES(mtx_) {
		isRaftCluster_ = !config.nodes.empty();
		requireSynchronization_ = std::move(requireSynchronization);
	});
}

void SharedSyncState::clearSyncState() noexcept {
	synchronized_.clear();
	initialSyncDone_ = false;
	rejectedAsyncReplConfig_.reset();
}

void SharedSyncState::resetRole() noexcept {
	if (next_.role == RaftInfo::Role::Leader) {
		++leadershipEpoch_;
	}
	clearSyncState();
	next_ = {};
	current_ = requestedRole();
}

void SharedSyncState::Reset() noexcept {
	modify([this]() RX_REQUIRES(mtx_) {
		resetRole();
		running_ = true;
	});
}

RoleState SharedSyncState::TryTransitRole(RoleState expected) noexcept {
	RoleState actual;
	modify([&]() RX_REQUIRES(mtx_) {
		actual = requestedRole();
		if (expected == actual) {
			if (current_.epoch != actual.epoch) {
				clearSyncState();
			}
			current_ = actual;
		}
	});
	return actual;
}

bool SharedSyncState::SetRole(RaftInfo info) noexcept {
	bool changed = false;
	modify([&]() RX_REQUIRES(mtx_) {
		if (running_ && next_ != info) {
			// Revoke on request. RoleSwitcher may never see Candidate between two terms of the same leader.
			if (next_.role == RaftInfo::Role::Leader) {
				++leadershipEpoch_;
			}
			next_ = info;
			changed = true;
		}
	});
	return changed;
}

void SharedSyncState::SetTerminated() noexcept {
	modify([this]() RX_REQUIRES(mtx_) {
		running_ = false;
		resetRole();
	});
}

Error SharedSyncState::RejectedAsyncReplConfig::CauseWithContext() const noexcept {
	return Error(errParams, "Newest async replication config of the cluster is not applied: {}", cause.whatStr());
}

void SharedSyncState::SetRejectedAsyncReplConfig(RejectedAsyncReplConfig&& config, uint64_t epoch) noexcept {
	modify([&]() RX_REQUIRES(mtx_) {
		if (isLeader(epoch)) {
			// Once granted, async permission remains valid until leadership is revoked.
			assertrx_dbg(!initialSyncDone_);
			rejectedAsyncReplConfig_ = std::move(config);
		}
	});
}

void SharedSyncState::ResetRejectedAsyncReplConfig(uint64_t epoch) noexcept {
	modify([&]() RX_REQUIRES(mtx_) {
		if (isLeader(epoch)) {
			rejectedAsyncReplConfig_.reset();
		}
	});
}

ReplPermission SharedSyncState::GetRaftReplPermission() const noexcept {
	shared_lock lck(mtx_);
	return {.error = isRaftReady() ? Error() : raftReplError(), .epoch = LeadershipEpoch()};
}

ReplPermission SharedSyncState::GetAsyncReplPermission() const noexcept {
	shared_lock lck(mtx_);
	Error err;
	if (const bool ready = isRaftReady(); !isAsyncReplAllowed(ready)) {
		err = ready && rejectedAsyncReplConfig_ ? rejectedAsyncReplConfig_->CauseWithContext() : raftReplError();
	}
	return {.error = std::move(err), .epoch = LeadershipEpoch()};
}

Error SharedSyncState::raftReplError() const noexcept {
	try {
		if (current_.info.role == RaftInfo::Role::None && next_.role == RaftInfo::Role::None) {
			return Error(errParams, "Node has role 'none', but role 'leader' is required to replicate");
		}
		if (current_.info.role == RaftInfo::Role::Leader && next_.role == RaftInfo::Role::Leader && current_.epoch != LeadershipEpoch()) {
			return Error(errParams, "Waiting for leadership epoch {} to be applied (current epoch {})", LeadershipEpoch(), current_.epoch);
		}
		if (!isLeader()) {
			return Error(errParams, "Current node has roles '{}:{}', but an applied leader role is required to replicate",
						 RaftInfo::RoleToStr(current_.info.role), RaftInfo::RoleToStr(next_.role));
		}
		return Error(errParams, "Initial sync of the RAFT leader is not done yet");
	} CATCH_AND_RETURN;
}

void SharedSyncState::Observers::Add(const void* key, std::function<void()> observer) {
	lock_guard lck(mtx_);
	observers_[key] = std::move(observer);
}

void SharedSyncState::Observers::Remove(const void* key) noexcept {
	lock_guard lck(mtx_);
	observers_.erase(key);
}

void SharedSyncState::Observers::Notify() noexcept {
	lock_guard lck(mtx_);
	for (const auto& [key, observer] : observers_) {
		if (observer) {
			observer();
		}
	}
}

}  // namespace reindexer::cluster
