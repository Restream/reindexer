#include "rolesynchronizer.h"
#include <algorithm>
#include "client/cororeindexer.h"
#include "client/reindexerconfig.h"
#include "cluster/config.h"
#include "clustertargetvalidator.h"
#include "core/dbconfig.h"
#include "core/namespace/namespacestat.h"
#include "core/rdxcontext.h"
#include "estl/looptask.h"
#include "estl/looptaskexecutor.h"
#include "net/ev/ev.h"
#include "rolesyncstatus.h"
#include "tools/logger.h"

namespace reindexer {
namespace cluster {

namespace {

constexpr auto kRolesSyncTimeout = std::chrono::seconds{10};
constexpr auto kRolesResetTimeout = std::chrono::seconds{10};

client::ReindexerConfig makeCoroReindexerConfig(const AsyncReplConfigData& oldConfig) {
	return client::ReindexerConfig{.FetchAmount = 10000,
								   .ReconnectAttempts = 0,
								   .NetTimeout = kRolesResetTimeout,
								   .EnableCompression = oldConfig.enableCompression,
								   .RequestDedicatedThread = false,
								   .AppName = oldConfig.appName,
								   .SyncRxCoroCount = 10,
								   .ReplToken = oldConfig.selfReplToken};
}

const DSN& getTargetDsn(net::ev::dynamic_loop& loop, const AsyncReplNodeConfig& target, const client::ReindexerConfig& config,
						int clusterId, const RdxDeadlineContext& deadline) {
	const auto& dsns{target.GetDSNs()};
	if (!target.IsClusterTarget()) {
		return dsns.front();
	}
	const auto leaderIndex{ValidateClusterTarget(loop, config, clusterId, dsns, &deadline)};
	if (!leaderIndex) {
		throw leaderIndex.error();
	}
	return dsns[*leaderIndex];
}

Error resetNamespaceRole(client::CoroReindexer& client, std::string_view ns, bool isClusterTarget, int sourceServerId) noexcept {
	Error status;
	try {
		if (isClusterTarget) {
			status = client.WithLSN(lsn_t(0, sourceServerId)).SetClusterOperationStatus(ns, ClusterOperationStatus{{}, true});
		} else {
			status = client.WithEmitterServerId(sourceServerId)
						 .SetClusterOperationStatus(ns, ClusterOperationStatus{{sourceServerId, ClusterOperationStatus::Role::None}});
		}
	} catch (Error& err) {
		status = std::move(err);
	} catch (...) {
		status = Error(errSystem, "Unknown error while resetting replication role");
	}
	return status;
}
}  // namespace

std::vector<RolesSynchronizer::ResetRoleTask> RolesSynchronizer::makeResetJobs(const AsyncReplConfigData& oldConfig,
																			   const AsyncReplConfigData& newConfig,
																			   const NsNamesHashSetT& localNamespaces,
																			   const ReplicationConfigData& baseConfig,
																			   const client::ReindexerConfig& clientConfig) {
	std::vector<ResetRoleTask> tasks;
	tasks.reserve(oldConfig.nodes.size());
	for (const auto& follower : oldConfig.nodes) {
		// 1. Select nodes with actual adresses
		std::vector<const AsyncReplNodeConfig*> targetNodes;
		const auto& oldDsns{follower.GetDSNs()};
		for (const auto& newNode : newConfig.nodes) {
			if (newNode.IsClusterTarget() != follower.IsClusterTarget()) {
				continue;
			}
			if (std::ranges::find_first_of(oldDsns, newNode.GetDSNs(), RelaxCompare) != oldDsns.end()) {
				targetNodes.emplace_back(&newNode);
			}
		}
		// 2. Create jobs only for namespaces that are absent in new config
		const auto& oldNamespaces{follower.Namespaces()->data};
		const auto& replicatedNamespaces{oldNamespaces.empty() ? localNamespaces : oldNamespaces};
		std::vector<NamespaceName> namespacesToReset;
		for (const auto& ns : replicatedNamespaces) {
			if (std::none_of(targetNodes.begin(), targetNodes.end(),
							 [&](const auto* target) { return target->Namespaces()->IsInList(ns); })) {
				namespacesToReset.emplace_back(ns);
			}
		}
		if (!namespacesToReset.empty()) {
			tasks.emplace_back(std::move(namespacesToReset), follower, baseConfig.serverID, baseConfig.clusterID, clientConfig);
		}
	}
	return tasks;
}

void RolesSynchronizer::synchronizeNode(const AsyncReplNodeConfig& target, const ReplicationConfigData& baseConfig,
										const client::ReindexerConfig& clientConfig, const RdxDeadlineContext& deadline,
										const NsNamesHashSetT& localNamespaces, RolesSyncNodeStatus& status) noexcept {
	try {
		const bool isClusterTarget{target.IsClusterTarget()};
		status.dsn = getTargetDsn(loop_, target, clientConfig, baseConfig.clusterID, deadline);

		const auto opts{
			client::ConnectOpts{}.WithExpectedClusterID(baseConfig.clusterID).WithReplicationSender({.clusterTarget = isClusterTarget})};

		client::CoroReindexer connection{clientConfig};
		auto client{connection.WithContext(&deadline)};
		if (auto err{client.Connect(status.dsn, loop_, opts)}; !err.ok()) {
			status.lastError = std::move(err);
			return;
		}

		std::vector<NamespaceDef> followerNamespaces;
		if (auto err{client.EnumNamespaces(followerNamespaces, EnumNamespacesOpts{}.OnlyNames().HideSystem().HideTemporary())}; !err.ok()) {
			status.lastError = std::move(err);
			return;
		}

		const auto& targetNamespaces{target.Namespaces()->data};
		const auto& replicatedNamespaces{targetNamespaces.empty() ? localNamespaces : targetNamespaces};
		for (const auto& ns : followerNamespaces) {
			if (replicatedNamespaces.count(ns.name) || (isClusterTarget && !localNamespaces.count(ns.name))) {
				continue;
			}

			if (deadline.GetCancelType() != CancelType::None) {
				status.lastError = Error{errTimeout, "Replication role synchronization timed out"};
				return;
			}

			ReplicationStateV2 state;
			if (auto err{client.GetReplState(ns.name, state)}; !err.ok()) {
				status.lastError = std::move(err);
				continue;
			}

			const auto& role{state.clusterStatus};
			const bool needsReset{isClusterTarget
									  ? role.sourceServerId == baseConfig.serverID && !role.isPrimary &&
											role.role == ClusterOperationStatus::Role::None
									  : role.role == ClusterOperationStatus::Role::SimpleReplica && role.leaderId == baseConfig.serverID};
			if (!needsReset) {
				continue;
			}

			++status.namespacesAttempted;
			if (auto err{resetNamespaceRole(client, ns.name, isClusterTarget, baseConfig.serverID)}; !err.ok()) {
				status.lastError = std::move(err);
				continue;
			}
			++status.namespacesReset;
		}
	} catch (const std::exception& ex) {
		status.lastError = Error{ex};
	}
}

RolesSyncResult RolesSynchronizer::SynchronizeRoles(const ReplicationConfigData& baseConfig, const AsyncReplConfigData& config,
													const NsNamesHashSetT& localNamespaces) noexcept {
	RolesSyncResult result;
	Error error{errSystem, "Unable to start replication role synchronization"};
	size_t node{0};
	try {
		result.nodes.reserve(config.nodes.size());
		for (const auto& node : config.nodes) {
			result.nodes.emplace_back(RolesSyncNodeStatus{.dsn = node.GetDSNs().front(), .lastError = {}});
		}
		if (result.nodes.empty()) {
			return result;
		}
		const auto clientConfig{makeCoroReindexerConfig(config)};
		const RdxDeadlineContext deadline{kRolesSyncTimeout};
		LoopTask::Completion completion;
		LoopTask loopTask{
			// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
			[&]() noexcept {
				try {
					for (; node < result.nodes.size(); ++node) {
						// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
						loop_.spawn([&, i = node]() noexcept {
							synchronizeNode(config.nodes[i], baseConfig, clientConfig, deadline, localNamespaces, result.nodes[i]);
						});
					}
					error = errOK;
				} catch (const std::exception& ex) {
					error = Error{ex};
				}
				return node != 0;
			},
			&completion,
		};
		tasksExecutor_.addTask(std::move(loopTask));
		completion.wait();
	} catch (const std::exception& ex) {
		error = Error{ex};
	}
	if (!error.ok()) {
		for (size_t i = node; i < result.nodes.size(); ++i) {
			result.nodes[i].lastError = error;
		}
		logFmt(LogError, "Unable to synchronize async replication roles: {}", error.what());
	}
	return result;
}

void RolesSynchronizer::ResetRemovedRoles(const ReplicationConfigData& baseConfig, const AsyncReplConfigData& oldConfig,
										  const AsyncReplConfigData& newConfig, const NsNamesHashSetT& localNamespaces) noexcept {
	try {
		auto resetJobs{makeResetJobs(oldConfig, newConfig, localNamespaces, baseConfig, makeCoroReindexerConfig(oldConfig))};
		if (resetJobs.empty()) {
			return;
		}
		// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
		LoopTask loopTask{[this, jobs = std::move(resetJobs), deadline = RdxDeadlineContext{kRolesResetTimeout}]() noexcept {
			bool scheduled{false};
			try {
				for (const auto& job : jobs) {
					// NOLINTNEXTLINE(rx-perf-lambda-to-std-function-allocation)
					loop_.spawn([this, &job, &deadline]() noexcept {
						try {
							const bool isClusterTarget{job.target.IsClusterTarget()};
							const auto& dsn{getTargetDsn(loop_, job.target, job.clientConfig, job.clusterId, deadline)};
							const auto opts{client::ConnectOpts{}
												.WithExpectedClusterID(job.clusterId)
												.WithReplicationSender({.clusterTarget = isClusterTarget})};
							client::CoroReindexer connection{job.clientConfig};
							auto client{connection.WithContext(&deadline)};
							if (auto err{client.Connect(dsn, loop_, opts)}; !err.ok()) {
								logFmt(LogWarning, "Unable to reset replication roles on '{}': {}", dsn, err.what());
								return;
							}
							for (const auto& ns : job.namespaces) {
								if (deadline.GetCancelType() != CancelType::None) {
									logFmt(LogWarning, "Replication role reset on '{}' timed out", dsn);
									break;
								}
								if (auto err{resetNamespaceRole(client, ns, isClusterTarget, job.sourceServerId)}; !err.ok()) {
									logFmt(LogWarning, "Unable to reset replication role for '{}' on '{}': {}", ns.ToLower(), dsn,
										   err.what());
								}
							}
						} catch (const std::exception& ex) {
							logFmt(LogWarning, "Unable to reset replication roles for target '{}': {}", job.target.GetDSNs().front(),
								   ex.what());
						}
					});
					scheduled = true;
				}
			} catch (const std::exception& ex) {
				logFmt(LogWarning, "Unable to schedule async replication role resets: {}", ex.what());
			}
			return scheduled;
		}};
		tasksExecutor_.addTask(std::move(loopTask));
	} catch (const std::exception& err) {
		logFmt(LogWarning, "Unable to reset removed async replication roles: {}", err.what());
	}
}
}  // namespace cluster
}  // namespace reindexer
