#pragma once

#include <stdlib.h>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "namespacename.h"
#include "tools/errors.h"
#include "tools/lsn.h"

namespace reindexer {

class WrSerializer;

struct [[nodiscard]] LRUCacheMemStat {
	void GetJSON(JsonBuilder& builder) const;

	size_t totalSize = 0;
	size_t itemsCount = 0;
	size_t emptyCount = 0;
	size_t hitCountLimit = 0;
};

struct [[nodiscard]] EmbedderStatus {
	void GetJSON(JsonBuilder& builder) const;
	bool lastRequestResult = true;
	Error lastError;
};

// Components of indexing_struct_size, excluding source strings and the query cache.
struct [[nodiscard]] TextIndexMemoryStats {
	void GetJSON(JsonBuilder& builder) const;
	size_t TotalSize() const noexcept {
		return wordsSize + wordsMapSize + wordIdsSize + suffixesSize + typosSize + postingsSize + vdocsSize + vdocMergeInfoSize +
			   vdocIdMapSize + freeVdocIdsSize + pendingVdocsSize + vdocSetSize + auxiliarySize;
	}

	size_t wordsSize = 0;
	size_t wordsMapSize = 0;
	size_t wordIdsSize = 0;
	size_t suffixesSize = 0;
	size_t typosSize = 0;
	size_t postingsSize = 0;
	// Subsets of postingsSize; do not add these to TotalSize().
	size_t postingsCapacitySize = 0;
	std::optional<size_t> packedDataSize;
	size_t vdocsSize = 0;
	size_t vdocMergeInfoSize = 0;
	size_t vdocIdMapSize = 0;
	size_t freeVdocIdsSize = 0;
	size_t pendingVdocsSize = 0;
	// Deduplication set keys only, preserving the existing accounting estimate.
	size_t vdocSetSize = 0;
	size_t auxiliarySize = 0;
};

struct [[nodiscard]] TextIndexStats {
	void GetJSON(JsonBuilder& builder) const;
	// Items represented by live virtual documents, counted before text deduplication.
	size_t indexedItemsCount = 0;
	// Live virtual documents (present in the dedup set).
	size_t totalVdocs = 0;
	// Removed slots waiting for reuse (free list).
	size_t removedVdocs = 0;
	// Permanently retired slots that cannot be reused (e.g. version exhausted).
	size_t deadVdocs = 0;
	// Dictionary entries, including words whose postings are all stale or already removed.
	size_t wordsCount = 0;
	// Distinct typo variants, including variants without skipped characters.
	size_t typosGroupsCount = 0;
	// Sum of key counts across all typo groups, including variants without skipped characters.
	size_t typosKeysCount = 0;
};

struct [[nodiscard]] IndexMemStat {
	void GetJSON(JsonBuilder& builder) const;
	std::string name;
	size_t uniqKeysCount = 0;
	size_t dataSize = 0;
	size_t idsetBTreeSize = 0;
	size_t idsetPlainSize = 0;
	size_t sortOrdersSize = 0;
	size_t indexingStructSize = 0;
	std::optional<TextIndexMemoryStats> indexingStructDetails;	// Fast-text indexes only
	size_t vectorsKeeperSize = 0;
	size_t columnSize = 0;
	size_t trackedUpdatesCount = 0;
	size_t trackedUpdatesBuckets = 0;
	size_t trackedUpdatesSize = 0;
	size_t trackedUpdatesOverflow = 0;
	std::optional<bool> isBuilt;  // KNN-indexes|fast-text indexes only
	std::optional<TextIndexStats> textIndexStats;
	LRUCacheMemStat idsetCache;
	std::optional<EmbedderStatus> upsertEmbedderStatus;
	std::optional<EmbedderStatus> queryEmbedderStatus;
	std::optional<bool> isQuantized;  // HNSW-indexes only
	size_t GetFullIndexStructSize() const noexcept {
		return idsetPlainSize + idsetBTreeSize + sortOrdersSize + columnSize + trackedUpdatesSize + indexingStructSize + vectorsKeeperSize;
	}
};

struct [[nodiscard]] EmbeddersCacheMemStat {
	void GetJSON(JsonBuilder& builder) const;
	std::string tag;
	size_t capacity = 0;
	LRUCacheMemStat cache;
	bool storageOK = false;
	bool storageEnabled = false;
	std::string storageStatus;
	std::string storagePath;
	uint64_t storageSize = 0;
};

// Role inside the RAFT cluster or the async replication setup. Database's status consists of this part only
struct [[nodiscard]] ClusterRoleStatus {
	enum class [[nodiscard]] Role { None, ClusterReplica, SimpleReplica };

	std::string_view RoleStr() const noexcept {
		using namespace std::string_view_literals;
		switch (role) {
			case Role::None:
				return "none"sv;
			case Role::ClusterReplica:
				return "cluster_replica"sv;
			case Role::SimpleReplica:
				return "simple_replica"sv;
		}
		return "<unknown>"sv;
	}

	int leaderId = -1;
	Role role = Role::None;
};

struct [[nodiscard]] ClusterOperationStatus : ClusterRoleStatus {
	void GetJSON(WrSerializer& ser) const;
	void GetJSON(JsonBuilder& builder) const;
	Error FromJSON(std::span<char> json);
	void FromJSON(const gason::JsonNode& root);

	// Data is owned by another node: RAFT/async leader or the external primary cluster
	bool IsReplica() const noexcept { return role != Role::None || !isPrimary; }

	// false: data is replicated from the external primary cluster (cluster-to-cluster async replication)
	bool isPrimary = true;
	// Server ID of the external node replicating this namespace to the RAFT cluster,
	// or -1 if isPrimary is true or the ID is unknown.
	int sourceServerId = -1;
};

struct [[nodiscard]] ReplicationState {
	enum class [[nodiscard]] Status { None, Idle, Error, Fatal, Syncing };

	virtual ~ReplicationState() = default;

	virtual void GetJSON(JsonBuilder& builder) const;
	void FromJSON(std::span<char>);

	// LSN of last change
	// updated from WAL when querying the structure
	lsn_t lastLsn;
	// Data hash
	uint64_t checksum = 0;
	// Data count
	int dataCount = 0;
	// Data updated
	uint64_t updatedUnixNano = 0;
	// Namespace version
	lsn_t nsVersion;
	// ClusterOperation status
	ClusterOperationStatus clusterStatus;
	// Shows, that namespaces was replicated in v3.
	// Required for the transition process only
	bool wasV3ReplicatedNS = false;
	// Admissible synchronization token
	std::string token;
};

// TODO: Rename this
struct [[nodiscard]] ReplicationStateV2 {
	void GetJSON(JsonBuilder& builder) const;
	void FromJSON(std::span<char>);

	// LSN of last change
	// updated from WAL when querying the structure
	lsn_t lastLsn;
	uint64_t checksum = 0;
	uint64_t dataCount = 0;
	lsn_t nsVersion;
	//
	ClusterOperationStatus clusterStatus;
};

struct [[nodiscard]] ReplicationStat final : public ReplicationState {
	void GetJSON(JsonBuilder& builder) const override;

	size_t walCount = 0;
	size_t walSize = 0;
	int16_t serverId = 0;
};

struct [[nodiscard]] TagsMatcherStat {
	void GetJSON(JsonBuilder&) const;

	unsigned tagsCount;
	int version;
	uint32_t stateToken;
};

struct [[nodiscard]] NamespaceMemStat {
	static constexpr std::string_view kNamespaceStatType{"namespace"};
	static constexpr std::string_view kEmbeddersStatType{"embedders"};

	void GetJSON(WrSerializer& ser) const;

	NamespaceName name;
	std::string type;
	std::string storagePath;
	bool storageOK = false;
	bool storageEnabled = false;
	std::string storageStatus;
	bool optimizationCompleted = false;
	size_t itemsCount = 0;
	size_t emptyItemsCount = 0;
	size_t stringsWaitingToBeDeletedSize = 0;
	struct [[nodiscard]] {
		size_t dataSize = 0;
		size_t indexesSize = 0;
		size_t cacheSize = 0;
		size_t indexOptimizerMemory = 0;
		size_t inmemoryStorageSize = 0;
	} Total;
	struct [[nodiscard]] {
		size_t proxySize = 0;
		size_t asyncBatchesSize = 0;
		size_t asyncUpdatesCount = 0;
	} Storage;
	ReplicationStat replication;
	LRUCacheMemStat joinCache;
	LRUCacheMemStat queryCache;
	std::vector<IndexMemStat> indexes;
	std::vector<EmbeddersCacheMemStat> embedders;
	TagsMatcherStat tagsMatcher;
};

struct [[nodiscard]] LRUCachePerfStat {
	enum class [[nodiscard]] State { DoesNotExist, Active, Inactive };

	void GetJSON(JsonBuilder& builder) const;
	uint64_t TotalQueries() const noexcept;
	double HitRate() const noexcept;

	State state = State::DoesNotExist;
	uint64_t hits = 0;
	uint64_t misses = 0;
};

struct [[nodiscard]] PerfStat {
	void GetJSON(JsonBuilder& builder) const;

	size_t totalHitCount;
	size_t totalAvgTimeUs;
	size_t totalAvgLockTimeUs;
	size_t lastSecHitCount;
	size_t lastSecAvgTimeUs;
	size_t lastSecAvgLockTimeUs;
	double stddev;
	size_t minTimeUs;
	size_t maxTimeUs;
};

struct [[nodiscard]] FlushPerfStat {
	void GetJSON(JsonBuilder& builder) const;

	uint64_t totalCount = 0;
	uint64_t lastSecCount = 0;
	uint64_t totalAvgLatencyUs = 0;
	uint64_t lastSecAvgLatencyUs = 0;
	uint64_t minLatencyUs = 0;
	uint64_t maxLatencyUs = 0;
	uint64_t lastFlushLatencyUs = 0;
	uint64_t totalFlushedUpdatesCount = 0;
	uint64_t lastSecFlushedUpdatesCount = 0;
	uint64_t lastFlushedUpdatesCount = 0;
};

struct [[nodiscard]] TxPerfStat {
	void GetJSON(JsonBuilder& builder) const;
	void FromJSON(const gason::JsonNode& node);

	size_t totalCount;
	size_t totalCopyCount;
	size_t avgStepsCount;
	size_t minStepsCount;
	size_t maxStepsCount;
	size_t avgPrepareTimeUs;
	size_t minPrepareTimeUs;
	size_t maxPrepareTimeUs;
	size_t avgCommitTimeUs;
	size_t minCommitTimeUs;
	size_t maxCommitTimeUs;
	size_t avgCopyTimeUs;
	size_t minCopyTimeUs;
	size_t maxCopyTimeUs;
};

struct [[nodiscard]] EmbedderCachePerfStat : LRUCachePerfStat {
	void GetJSON(JsonBuilder& builder) const;

	std::string tag;
};

struct [[nodiscard]] EmbedderPerfStat {
	void GetJSON(JsonBuilder& builder) const;
	unsigned int totalQueriesCount = 0;
	unsigned int totalEmbedDocumentsCount = 0;
	unsigned int lastSecQps = 0;
	unsigned int lastSecDps = 0;
	unsigned int totalErrorsCount = 0;
	unsigned int lastSecErrorsCount = 0;
	unsigned int connInUse = 0;
	unsigned int lastSecAvgConnInUse = 0;
	unsigned int totalAvgLatencyUs = 0;
	unsigned int lastSecAvgLatencyUs = 0;
	unsigned int maxLatencyUs = 0;
	unsigned int minLatencyUs = 0;
	unsigned int totalAvgConnAwaitLatencyUs = 0;
	unsigned int lastSecAvgConnAwaitLatencyUs = 0;
	unsigned int totalAvgEmbedLatencyUs = 0;
	unsigned int lastSecAvgEmbedLatencyUs = 0;
	unsigned int maxEmbedLatencyUs = 0;
	unsigned int minEmbedLatencyUs = 0;
	unsigned int totalAvgCacheLatencyUs = 0;
	unsigned int lastSecAvgCacheLatencyUs = 0;
	unsigned int maxCacheLatencyUs = 0;
	unsigned int minCacheLatencyUs = 0;
	unsigned int inputTrafficTotalBytes = 0;
	unsigned int outputTrafficTotalBytes = 0;
	EmbedderCachePerfStat cacheStat;
};

struct [[nodiscard]] IndexPerfStat {
	IndexPerfStat() = default;
	IndexPerfStat(const std::string& n, PerfStat&& s, PerfStat&& c, PerfStat&& cl = {})
		: name(n), selects(std::move(s)), commits(std::move(c)), cleans(std::move(cl)) {}

	void GetJSON(JsonBuilder& builder) const;

	std::string name;
	PerfStat selects;
	PerfStat commits;
	PerfStat cleans;
	LRUCachePerfStat cache;

	std::optional<EmbedderPerfStat> upsertEmbedder;
	std::optional<EmbedderPerfStat> queryEmbedder;
};

struct [[nodiscard]] NamespacePerfStat {
	void GetJSON(WrSerializer& ser) const;

	NamespaceName name;
	PerfStat updates;
	PerfStat selects;
	TxPerfStat transactions;
	FlushPerfStat flushes;
	std::vector<IndexPerfStat> indexes;
	LRUCachePerfStat joinCache;
	LRUCachePerfStat queryCountCache;
};

}  // namespace reindexer
