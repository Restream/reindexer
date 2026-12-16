#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace reindexer {

class IClientsStats;
class IExternalEventsListener;

/// Runtime configuration of the embedding module. Every value of the fields is valid.
struct [[nodiscard]] EmbeddingRuntimeConfig {
	/// Threads the module may use inside one operator; 0 means the number of logical processors, capped like the background thread
	/// pool. Process-wide: the first call that initializes the module fixes the value, even if its model load fails; a later value only
	/// produces a warning.
	uint16_t intraOpNumThreads = 0;
	/// Encode calls running at the same time on one model; 0 means the number of logical processors, capped like the background thread
	/// pool.
	uint16_t maxConcurrency = 0;
};

// NOLINTBEGIN(performance-unnecessary-value-param) // TODO: Temprorary comment to avoid false-positive on warning on moved params

struct [[nodiscard]] ReindexerConfig {
	ReindexerConfig& WithClientStats(IClientsStats* cs) noexcept {
		clientsStats = cs;
		return *this;
	}
	// NOLINTNEXTLINE(performance-unnecessary-value-param)
	ReindexerConfig& WithDBName(std::string _dbName) noexcept {
		dbName = std::move(_dbName);
		return *this;
	}
	ReindexerConfig& WithUpdatesSize(size_t val) noexcept {
		if (val) {
			maxReplUpdatesSize = val;
		}
		return *this;
	}
	ReindexerConfig& WithAllocatorCacheLimits(int64_t cacheLimit, float maxCachePart) noexcept {
		allocatorCacheLimit = cacheLimit;
		allocatorCachePart = maxCachePart;
		return *this;
	}
	ReindexerConfig& WithBackgroundThreads(size_t val) noexcept {
		backgroundThreads = val;
		return *this;
	}
	// NOLINTNEXTLINE(performance-unnecessary-value-param)
	ReindexerConfig& WithEmbeddingRuntimeConfig(EmbeddingRuntimeConfig val) noexcept {
		embedding = val;
		return *this;
	}

	/// Object for receiving clients statistics
	IClientsStats* clientsStats = nullptr;
	/// DB name to register in the events manager
	std::string dbName;
	/// Max pending replication updates size in bytes
	size_t maxReplUpdatesSize = 1024 * 1024 * 1024;
	/// Recommended maximum free cache size of tcmalloc memory allocator in bytes
	int64_t allocatorCacheLimit = -1;
	/// Recommended maximum free cache size of tcmalloc memory allocator in relation to total reindexer allocated memory size, in units
	float allocatorCachePart = -1.0;
	/// Number of threads in the process-wide background thread pool (fulltext and other indexes).
	/// 0 means the thread count is chosen automatically based on the number of CPU cores.
	/// The value of the first created Reindexer instance is used.
	size_t backgroundThreads = 0;
	/// Runtime configuration of the embedding module. Only intraOpNumThreads is process-wide; maxConcurrency belongs to this instance.
	EmbeddingRuntimeConfig embedding;
};

// NOLINTEND(performance-unnecessary-value-param) // Temprorary comment to avoid false-positive on warning on moved params

}  // namespace reindexer
