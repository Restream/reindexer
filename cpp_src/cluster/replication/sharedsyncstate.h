#pragma once

#include <atomic>
#include <functional>
#include <optional>
#include "cluster/config.h"
#include "core/namespace/namespacename.h"
#include "estl/contexted_cond_var.h"
#include "estl/fast_hash_map.h"
#include "estl/mutex.h"
#include "estl/shared_mutex.h"
#include "estl/thread_annotation_attributes.h"

namespace reindexer::cluster {

static constexpr size_t k16kCoroStack = 16 * 1024;

struct [[nodiscard]] RoleState {
	RaftInfo info;
	uint64_t epoch = 0;
	bool operator==(const RoleState&) const noexcept = default;
};

struct [[nodiscard]] ReplPermission {
	Error error;
	uint64_t epoch = 0;
};

class [[nodiscard]] SharedSyncState {
	using MtxT = shared_timed_mutex;

public:
	using ContainerT = NsNamesHashSetT;
	// The newest config of the cluster, which the leader has failed to apply during its initial sync
	struct [[nodiscard]] RejectedAsyncReplConfig {
		Error CauseWithContext() const noexcept;

		int64_t sourceId;
		Error cause;
	};

	bool ExcludeSynchronizedNamespacesFrom(ContainerT& namespaces, uint64_t epoch) const RX_REQUIRES(!mtx_);
	bool MarkSynchronized(NamespaceName name, uint64_t epoch) RX_REQUIRES(!mtx_);
	bool MarkSynchronized(uint64_t epoch) noexcept RX_REQUIRES(!mtx_);
	// The config is kept after the cluster's stop: until the next start the node rejects writes to the cluster's namespaces and does
	// not replicate asynchronously
	void Configure(const ClusterConfigData& config) RX_REQUIRES(!mtx_);
	void Reset() noexcept RX_REQUIRES(!mtx_);
	template <typename ContextT>
	void AwaitInitialSync(const NamespaceName& name, const ContextT& ctx) const RX_REQUIRES(!mtx_) {
		assertrx_dbg(!name.empty());
		awaitInitialSync([this, &name]() RX_REQUIRES_SHARED(mtx_) noexcept { return isInitialSyncDone(name); }, ctx);
	}
	template <typename ContextT>
	void AwaitInitialSync(const ContextT& ctx) const RX_REQUIRES(!mtx_) {
		awaitInitialSync([this]() RX_REQUIRES_SHARED(mtx_) noexcept { return isInitialSyncDone(); }, ctx);
	}
	bool IsInitialSyncDone(const NamespaceName& name) const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return isInitialSyncDone(name);
	}
	bool IsInitialSyncDone() const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return isInitialSyncDone();
	}
	bool IsClusterNamespace(std::string_view name) const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return isRequireSync(name);
	}
	RoleState TryTransitRole(RoleState expected) noexcept RX_REQUIRES(!mtx_);
	template <typename ContextT>
	RaftInfo AwaitRole(bool allowTransitState, const ContextT& ctx) const RX_REQUIRES(!mtx_) {
		assertrx_dbg(ctx.GetOriginLSN().isEmpty() || ctx.IsCancelable());

		shared_lock lck(mtx_);
		cond_.wait(
			lck,
			[this, allowTransitState]() RX_REQUIRES_SHARED(mtx_) {
				return !running_ || (current_ == requestedRole() && (allowTransitState || current_.info.role == RaftInfo::Role::Leader ||
																	 current_.info.role == RaftInfo::Role::Follower));
			},
			ctx);
		return current_.info;
	}
	bool SetRole(RaftInfo info) noexcept RX_REQUIRES(!mtx_);
	std::pair<RoleState, RoleState> GetRolesPair() const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return {current_, requestedRole()};
	}
	RaftInfo CurrentRole() const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return current_.info;
	}
	void SetTerminated() noexcept RX_REQUIRES(!mtx_);
	// Is reset on the leader's role switch and by the successful applying of the cluster's config: on the initial sync's retry or by the
	// action 'apply_async_replication_config'
	void SetRejectedAsyncReplConfig(RejectedAsyncReplConfig&& config, uint64_t epoch) noexcept RX_REQUIRES(!mtx_);
	void ResetRejectedAsyncReplConfig(uint64_t epoch) noexcept RX_REQUIRES(!mtx_);
	std::optional<RejectedAsyncReplConfig> GetRejectedAsyncReplConfig() const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return rejectedAsyncReplConfig_;
	}
	bool IsRaftCluster() const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return isRaftCluster_;
	}
	uint64_t LeadershipEpoch() const noexcept { return leadershipEpoch_.load(std::memory_order_acquire); }
	bool IsLeader(uint64_t epoch) const noexcept RX_REQUIRES(!mtx_) {
		shared_lock lck(mtx_);
		return isLeader(epoch);
	}
	ReplPermission GetRaftReplPermission() const noexcept RX_REQUIRES(!mtx_);
	ReplPermission GetAsyncReplPermission() const noexcept RX_REQUIRES(!mtx_);
	// The observer is called by the thread, which has changed either replication permission, and must not throw or lock anything
	void AddReplPermissionObserver(const void* key, std::function<void()> observer) {
		replPermissionObservers_.Add(key, std::move(observer));
	}
	// Awaits the observer's call in progress
	void RemoveReplPermissionObserver(const void* key) noexcept { replPermissionObservers_.Remove(key); }

private:
	class [[nodiscard]] Observers {
	public:
		void Add(const void* key, std::function<void()> observer) RX_REQUIRES(!mtx_);
		void Remove(const void* key) noexcept RX_REQUIRES(!mtx_);
		void Notify() noexcept RX_REQUIRES(!mtx_);

	private:
		mutex mtx_;
		fast_hash_map<const void*, std::function<void()>> observers_ RX_GUARDED_BY(mtx_);
	};

	template <typename PredicateT, typename ContextT>
	void awaitInitialSync(const PredicateT& isDone, const ContextT& ctx) const RX_REQUIRES(!mtx_) {
		assertrx_dbg(ctx.GetOriginLSN().isEmpty() || ctx.IsCancelable());

		shared_lock lck(mtx_);
		while (!isDone()) {
			if (!running_) {
				throw Error(errTerminated, "RAFT cluster is not running");
			}
			if (next_.role == RaftInfo::Role::Follower) {
				throw Error(errWrongReplicationData, "Node role was changed to follower");
			}
			cond_.wait(
				lck,
				[this, &isDone]()
					RX_REQUIRES_SHARED(mtx_) noexcept { return isDone() || !running_ || next_.role == RaftInfo::Role::Follower; },
				ctx);
		}
	}
	Error raftReplError() const noexcept RX_REQUIRES_SHARED(mtx_);
	template <typename F>
	void modify(F&& modifier) noexcept RX_REQUIRES(!mtx_);
	void clearSyncState() noexcept RX_REQUIRES(mtx_);
	void resetRole() noexcept RX_REQUIRES(mtx_);
	RoleState requestedRole() const noexcept RX_REQUIRES_SHARED(mtx_) { return {.info = next_, .epoch = LeadershipEpoch()}; }
	bool isLeader() const noexcept RX_REQUIRES_SHARED(mtx_) {
		return running_ && isRaftCluster_ && current_.info.role == RaftInfo::Role::Leader && current_ == requestedRole();
	}
	bool isLeader(uint64_t epoch) const noexcept RX_REQUIRES_SHARED(mtx_) { return current_.epoch == epoch && isLeader(); }
	bool isRaftReady() const noexcept RX_REQUIRES_SHARED(mtx_) { return initialSyncDone_ && isLeader(); }
	bool isAsyncReplAllowed(bool raftReady) const noexcept RX_REQUIRES_SHARED(mtx_) {
		return !isRaftCluster_ || (raftReady && !rejectedAsyncReplConfig_);
	}
	bool isInitialSyncDone(const NamespaceName& name) const noexcept RX_REQUIRES_SHARED(mtx_) {
		return !isRequireSync(name) || (isLeader() && (initialSyncDone_ || synchronized_.count(name)));
	}
	bool isInitialSyncDone() const noexcept RX_REQUIRES_SHARED(mtx_) { return !isRaftCluster_ || isRaftReady(); }
	template <typename NameT>
	bool isRequireSync(const NameT& name) const noexcept RX_REQUIRES_SHARED(mtx_) {
		assertrx_dbg(!name.empty());
		return isRaftCluster_ && (requireSynchronization_.empty() || requireSynchronization_.count(name));
	}

	mutable MtxT mtx_;
	mutable contexted_cond_var cond_;
	ContainerT synchronized_ RX_GUARDED_BY(mtx_);
	ContainerT requireSynchronization_ RX_GUARDED_BY(mtx_);
	bool isRaftCluster_ RX_GUARDED_BY(mtx_) = false;
	RoleState current_ RX_GUARDED_BY(mtx_);
	RaftInfo next_ RX_GUARDED_BY(mtx_);
	bool running_ RX_GUARDED_BY(mtx_) = false;
	bool initialSyncDone_ RX_GUARDED_BY(mtx_) = false;
	std::atomic<uint64_t> leadershipEpoch_ = 0;
	std::optional<RejectedAsyncReplConfig> rejectedAsyncReplConfig_ RX_GUARDED_BY(mtx_);
	Observers replPermissionObservers_;
};

}  // namespace reindexer::cluster
