#pragma once

#include <span>
#include "estl/expected.h"
#include "tools/dsn.h"

namespace reindexer {
struct IRdxCancelContext;
}

namespace reindexer::net::ev {
class dynamic_loop;
}

namespace reindexer::client {
struct ReindexerConfig;
class CoroReindexer;
}  // namespace reindexer::client

namespace reindexer::cluster {

struct ReplThreadConfig;

/// @brief Checks the secondary RAFT cluster for compatibility, membership, quorum and a synchronized leader.
/// @param loop - Event loop for RPC requests.
/// @param config - Replication thread settings.
/// @param dsns - Addresses of all secondary cluster members.
/// @return Index of the leader in `dsns`, or an error.
Expected<size_t> ValidateClusterTarget(net::ev::dynamic_loop& loop, const ReplThreadConfig& config, std::span<const DSN> dsns) noexcept;

/// @brief Validates the secondary RAFT cluster with explicit RPC settings.
/// @param loop - Event loop for RPC requests.
/// @param config - RPC client settings.
/// @param clusterId - Expected cluster ID.
/// @param dsns - Addresses of all secondary cluster members.
/// @param ctx - Optional cancellation or deadline context for RPC requests.
/// @return Index of the leader in `dsns`, or an error.
Expected<size_t> ValidateClusterTarget(net::ev::dynamic_loop& loop, const client::ReindexerConfig& config, int clusterId,
									   std::span<const DSN> dsns, const IRdxCancelContext* ctx) noexcept;
/// Checks, that the server of the client's current session supports async replication to the RAFT cluster
Error CheckClusterTargetCompatibility(client::CoroReindexer& client, const DSN& dsn) noexcept;

}  // namespace reindexer::cluster
