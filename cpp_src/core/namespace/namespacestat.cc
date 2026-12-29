#include "namespacestat.h"
#include "core/cjson/jsonbuilder.h"
#include "gason/gason.h"

namespace reindexer {

using namespace std::string_view_literals;

void TagsMatcherStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("tags_count", tagsCount);
	builder.Put("max_tags_count", ctag::kNameMax);
	builder.Put("version", version);
	builder.Put("state_token", stateToken);
}

void NamespaceMemStat::GetJSON(WrSerializer& ser) const {
	JsonBuilder builder(ser);

	builder.Put("name", name);
	builder.Put("type", type);
	builder.Put("items_count", itemsCount);

	if (emptyItemsCount) {
		builder.Put("empty_items_count", emptyItemsCount);
	}

	builder.Put("strings_waiting_to_be_deleted_size", stringsWaitingToBeDeletedSize);
	builder.Put("storage_ok", storageOK);
	builder.Put("storage_status", storageStatus);
	builder.Put("storage_enabled", storageEnabled);
	builder.Put("storage_path", storagePath);

	builder.Put("optimization_completed", optimizationCompleted);

	auto total = builder.Object("total");
	total.Put("data_size", Total.dataSize);
	total.Put("indexes_size", Total.indexesSize);
	total.Put("cache_size", Total.cacheSize);
	total.Put("index_optimizer_memory", Total.indexOptimizerMemory);
	total.Put("inmemory_storage_size", Total.inmemoryStorageSize);
	total.End();

	{
		auto storage = builder.Object("storage");
		storage.Put("proxy_size", Storage.proxySize);
		storage.Put("async_batches_size", Storage.asyncBatchesSize);
		storage.Put("async_updates_count", Storage.asyncUpdatesCount);
	}

	if (type.empty() || type == kNamespaceStatType) {
		{
			auto obj = builder.Object("replication");
			replication.GetJSON(obj);
		}

		{
			auto obj = builder.Object("join_cache");
			joinCache.GetJSON(obj);
		}
		{
			auto obj = builder.Object("query_cache");
			queryCache.GetJSON(obj);
		}

		{
			auto arr = builder.Array("indexes");
			for (const auto& index : indexes) {
				auto obj = arr.Object();
				index.GetJSON(obj);
			}
		}
	} else {
		assertrx_throw(type == kEmbeddersStatType);

		auto arr = builder.Array("embedding_caches");
		for (const auto& embedder : embedders) {
			auto obj = arr.Object();
			embedder.GetJSON(obj);
		}
	}
	{
		auto tagsMatcherJson = builder.Object("tags_matcher");
		tagsMatcher.GetJSON(tagsMatcherJson);
	}
}

void LRUCacheMemStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("total_size", totalSize);
	builder.Put("items_count", itemsCount);
	builder.Put("empty_count", emptyCount);
	builder.Put("hit_count_limit", hitCountLimit);
}

void EmbedderStatus::GetJSON(JsonBuilder& builder) const {
	builder.Put("last_request_result", lastRequestResult ? "OK"sv : "ERROR"sv);
	{
		auto err = builder.Object("last_error");
		err.Put("code", unsigned(lastError.code()));
		err.Put("message", lastError.whatStr());
	}
}

void TextIndexMemoryStats::GetJSON(JsonBuilder& builder) const {
	builder.Put("words_size", wordsSize);
	builder.Put("words_map_size", wordsMapSize);
	builder.Put("word_ids_size", wordIdsSize);
	builder.Put("suffixes_size", suffixesSize);
	builder.Put("typos_size", typosSize);
	builder.Put("postings_size", postingsSize);
	builder.Put("postings_capacity_size", postingsCapacitySize);
	if (packedDataSize.has_value()) {
		builder.Put("packed_data_size", *packedDataSize);
	}
	builder.Put("vdocs_size", vdocsSize);
	builder.Put("vdoc_merge_info_size", vdocMergeInfoSize);
	builder.Put("vdoc_id_map_size", vdocIdMapSize);
	builder.Put("free_vdoc_ids_size", freeVdocIdsSize);
	builder.Put("pending_vdocs_size", pendingVdocsSize);
	builder.Put("vdoc_set_size", vdocSetSize);
	builder.Put("auxiliary_size", auxiliarySize);
}

void TextIndexStats::GetJSON(JsonBuilder& builder) const {
	builder.Put("indexed_items_count", indexedItemsCount);
	builder.Put("total_vdocs", totalVdocs);
	builder.Put("removed_vdocs", removedVdocs);
	builder.Put("dead_vdocs", deadVdocs);
	builder.Put("words_count", wordsCount);
	builder.Put("typos_groups_count", typosGroupsCount);
	builder.Put("typos_keys_count", typosKeysCount);
}

void IndexMemStat::GetJSON(JsonBuilder& builder) const {
	if (uniqKeysCount) {
		builder.Put("uniq_keys_count", uniqKeysCount);
	}
	if (trackedUpdatesCount) {
		builder.Put("tracked_updates_count", trackedUpdatesCount);
	}
	if (trackedUpdatesBuckets) {
		builder.Put("tracked_updates_buckets", trackedUpdatesBuckets);
	}
	if (trackedUpdatesSize) {
		builder.Put("tracked_updates_size", trackedUpdatesSize);
	}
	if (trackedUpdatesOverflow) {
		builder.Put("tracked_updates_overflow", trackedUpdatesOverflow);
	}
	if (dataSize) {
		builder.Put("data_size", dataSize);
	}
	if (idsetBTreeSize) {
		builder.Put("idset_btree_size", idsetBTreeSize);
	}
	if (idsetPlainSize) {
		builder.Put("idset_plain_size", idsetPlainSize);
	}
	if (sortOrdersSize) {
		builder.Put("sort_orders_size", sortOrdersSize);
	}
	if (columnSize) {
		builder.Put("column_size", columnSize);
	}
	if (indexingStructSize) {
		builder.Put("indexing_struct_size", indexingStructSize);
	}
	if (indexingStructDetails.has_value()) {
		auto obj = builder.Object("indexing_struct_details");
		indexingStructDetails->GetJSON(obj);
	}
	if (vectorsKeeperSize) {
		builder.Put("vectors_keeper_size", vectorsKeeperSize);
	}
	if (isBuilt.has_value()) {
		builder.Put("is_built", isBuilt.value());
	}
	if (textIndexStats.has_value()) {
		auto obj = builder.Object("text_index_stats");
		textIndexStats->GetJSON(obj);
	}
	if (isQuantized.has_value()) {
		builder.Put("is_quantized", isQuantized.value());
	}

	if (idsetCache.totalSize || idsetCache.itemsCount || idsetCache.emptyCount || idsetCache.hitCountLimit) {
		auto obj = builder.Object("idset_cache");
		idsetCache.GetJSON(obj);
	}
	if (upsertEmbedderStatus.has_value()) {
		auto objEmb = builder.Object("upsert_embedder");
		{
			auto objStatus = objEmb.Object("status");
			upsertEmbedderStatus->GetJSON(objStatus);
		}
	}
	if (queryEmbedderStatus.has_value()) {
		auto objEmb = builder.Object("query_embedder");
		{
			auto objStatus = objEmb.Object("status");
			queryEmbedderStatus->GetJSON(objStatus);
		}
	}

	builder.Put("name", name);
}

void EmbeddersCacheMemStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("cache_tag", tag);
	builder.Put("capacity", capacity);
	{
		auto obj = builder.Object("cache");
		cache.GetJSON(obj);
	}
	builder.Put("storage_ok", storageOK);
	builder.Put("storage_status", storageStatus);
	builder.Put("storage_path", storagePath);
	builder.Put("storage_size", storageSize);
}

void PerfStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("total_queries_count", totalHitCount);
	builder.Put("total_avg_latency_us", totalAvgTimeUs);
	builder.Put("total_avg_lock_time_us", totalAvgLockTimeUs);
	builder.Put("last_sec_qps", lastSecHitCount);
	builder.Put("last_sec_avg_lock_time_us", lastSecAvgLockTimeUs);
	builder.Put("last_sec_avg_latency_us", lastSecAvgTimeUs);
	builder.Put("latency_stddev", stddev);
	builder.Put("min_latency_us", minTimeUs);
	builder.Put("max_latency_us", maxTimeUs);
}

void FlushPerfStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("total_count", totalCount);
	builder.Put("last_sec_count", lastSecCount);
	builder.Put("total_avg_latency_us", totalAvgLatencyUs);
	builder.Put("last_sec_avg_latency_us", lastSecAvgLatencyUs);
	builder.Put("min_latency_us", minLatencyUs);
	builder.Put("max_latency_us", maxLatencyUs);
	builder.Put("last_flush_latency_us", lastFlushLatencyUs);
	builder.Put("total_flushed_updates_count", totalFlushedUpdatesCount);
	builder.Put("last_sec_flushed_updates_count", lastSecFlushedUpdatesCount);
	builder.Put("last_flushed_updates_count", lastFlushedUpdatesCount);
}

void NamespacePerfStat::GetJSON(WrSerializer& ser) const {
	JsonBuilder builder(ser);

	builder.Put("name", name);
	{
		auto obj = builder.Object("updates");
		updates.GetJSON(obj);
	}
	{
		auto obj = builder.Object("selects");
		selects.GetJSON(obj);
	}
	{
		auto obj = builder.Object("transactions");
		transactions.GetJSON(obj);
	}
	{
		auto obj = builder.Object("flushes");
		flushes.GetJSON(obj);
	}
	if (queryCountCache.state != LRUCachePerfStat::State::DoesNotExist) {
		auto obj = builder.Object("query_count_cache");
		queryCountCache.GetJSON(obj);
	}
	if (joinCache.state != LRUCachePerfStat::State::DoesNotExist) {
		auto obj = builder.Object("join_cache");
		joinCache.GetJSON(obj);
	}

	auto arr = builder.Array("indexes");

	for (const auto& index : indexes) {
		auto obj = arr.Object();
		index.GetJSON(obj);
	}
}

void EmbedderCachePerfStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("cache_tag", tag);
	LRUCachePerfStat::GetJSON(builder);
}

void EmbedderPerfStat::GetJSON(JsonBuilder& builder) const {
	if (!cacheStat.tag.empty()) {
		auto cacheNode = builder.Object("cache");
		cacheStat.GetJSON(cacheNode);
	}

	builder.Put("total_queries_count", totalQueriesCount);
	builder.Put("total_embed_documents_count", totalEmbedDocumentsCount);
	builder.Put("last_sec_qps", lastSecQps);
	builder.Put("last_sec_dps", lastSecDps);
	builder.Put("total_errors_count", totalErrorsCount);
	builder.Put("last_sec_errors_count", lastSecErrorsCount);
	builder.Put("conn_in_use", connInUse);
	builder.Put("last_sec_avg_conn_in_use", lastSecAvgConnInUse);
	builder.Put("total_avg_latency_us", totalAvgLatencyUs);
	builder.Put("last_sec_avg_latency_us", lastSecAvgLatencyUs);
	builder.Put("max_latency_us", maxLatencyUs);
	builder.Put("min_latency_us", minLatencyUs);
	builder.Put("total_avg_conn_await_latency_us", totalAvgConnAwaitLatencyUs);
	builder.Put("last_sec_avg_conn_await_latency_us", lastSecAvgConnAwaitLatencyUs);
	builder.Put("total_avg_embed_latency_us", totalAvgEmbedLatencyUs);
	builder.Put("last_sec_avg_embed_latency_us", lastSecAvgEmbedLatencyUs);
	builder.Put("max_embed_latency_us", maxEmbedLatencyUs);
	builder.Put("min_embed_latency_us", minEmbedLatencyUs);
	builder.Put("total_avg_cache_latency_us", totalAvgCacheLatencyUs);
	builder.Put("last_sec_avg_cache_latency_us", lastSecAvgCacheLatencyUs);
	builder.Put("max_cache_latency_us", maxCacheLatencyUs);
	builder.Put("min_cache_latency_us", minCacheLatencyUs);
	builder.Put("input_traffic_total_bytes", inputTrafficTotalBytes);
	builder.Put("output_traffic_total_bytes", outputTrafficTotalBytes);
}

void IndexPerfStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("name", name);
	{
		auto obj = builder.Object("selects");
		selects.GetJSON(obj);
	}
	{
		auto obj = builder.Object("commits");
		commits.GetJSON(obj);
	}
	{
		auto obj = builder.Object("cleans");
		cleans.GetJSON(obj);
	}
	if (cache.state != LRUCachePerfStat::State::DoesNotExist) {
		auto obj = builder.Object("cache");
		cache.GetJSON(obj);
	}

	if (upsertEmbedder.has_value()) {
		auto obj = builder.Object("upsert_embedder");
		upsertEmbedder->GetJSON(obj);
	}

	if (queryEmbedder.has_value()) {
		auto obj = builder.Object("query_embedder");
		queryEmbedder->GetJSON(obj);
	}
}

static bool LoadLsn(lsn_t& to, const gason::JsonNode& node) {
	if (!node.isEmpty()) {
		if (node.value.getTag() == gason::JsonTag::OBJECT) {
			to.FromJSON(node);
		} else {
			to = lsn_t(node.As<int64_t>());
		}
		return true;
	}
	return false;
}

void ReplicationState::GetJSON(JsonBuilder& builder) const {
	builder.Put("last_lsn", int64_t(lastLsn));
	{
		auto lastLsnObj = builder.Object("last_lsn_v2");
		lastLsn.GetJSON(lastLsnObj);
	}

	builder.Put("checksum", checksum);
	builder.Put("data_count", dataCount);
	builder.Put("updated_unix_nano", int64_t(updatedUnixNano));
	builder.Put("admissible_token", token);
	{
		auto nsVersionObj = builder.Object("ns_version");
		nsVersion.GetJSON(nsVersionObj);
	}
	{
		auto clStatusObj = builder.Object("clusterization_status");
		clusterStatus.GetJSON(clStatusObj);
	}
}

void ReplicationState::FromJSON(std::span<char> json) {
	try {
		gason::JsonParser parser;
		auto root = parser.Parse(json);

		if (!LoadLsn(lastLsn, root["last_lsn_v2"])) {
			lastLsn = lsn_t(root["last_lsn"].As<int64_t>());
		}

		checksum = root["checksum"].As<uint64_t>();
		dataCount = root["data_count"].As<int>();
		updatedUnixNano = root["updated_unix_nano"].As<uint64_t>();
		token = root["admissible_token"].As<std::string>();
		std::ignore = LoadLsn(nsVersion, root["ns_version"]);
		auto clStatusNode = root["clusterization_status"];
		if (!clStatusNode.isEmpty()) {
			clusterStatus.FromJSON(clStatusNode);
		}
		{
			// v3 legacy
			lsn_t lastUpstreamLSN;
			wasV3ReplicatedNS = LoadLsn(lastUpstreamLSN, root["last_upstream_lsn"]) && !lastUpstreamLSN.isEmpty();
			wasV3ReplicatedNS = wasV3ReplicatedNS || root["slave_mode"].As<bool>(false);
		}

	} catch (const gason::Exception& ex) {
		throw Error(errParseJson, "ReplicationState: {}", ex.what());
	}
}

void ReplicationStat::GetJSON(JsonBuilder& builder) const {
	ReplicationState::GetJSON(builder);
	builder.Put("wal_count", walCount);
	builder.Put("wal_size", walSize);
	builder.Put("server_id", serverId);
}

void TxPerfStat::GetJSON(JsonBuilder& builder) const {
	builder.Put("total_count", totalCount);
	builder.Put("total_copy_count", totalCopyCount);
	builder.Put("avg_steps_count", avgStepsCount);
	builder.Put("min_steps_count", minStepsCount);
	builder.Put("max_steps_count", maxStepsCount);
	builder.Put("avg_prepare_time_us", avgPrepareTimeUs);
	builder.Put("min_prepare_time_us", minPrepareTimeUs);
	builder.Put("max_prepare_time_us", maxPrepareTimeUs);
	builder.Put("avg_commit_time_us", avgCommitTimeUs);
	builder.Put("min_commit_time_us", minCommitTimeUs);
	builder.Put("max_commit_time_us", maxCommitTimeUs);
	builder.Put("avg_copy_time_us", avgCopyTimeUs);
	builder.Put("min_copy_time_us", minCopyTimeUs);
	builder.Put("max_copy_time_us", maxCopyTimeUs);
}

void TxPerfStat::FromJSON(const gason::JsonNode& node) {
	totalCount = node["total_count"].As<size_t>(totalCount);
	totalCopyCount = node["total_copy_count"].As<size_t>(totalCopyCount);
	avgStepsCount = node["avg_steps_count"].As<size_t>(avgStepsCount);
	minStepsCount = node["min_steps_count"].As<size_t>(minStepsCount);
	maxStepsCount = node["max_steps_count"].As<size_t>(maxStepsCount);
	avgPrepareTimeUs = node["avg_prepare_time_us"].As<size_t>(avgPrepareTimeUs);
	minPrepareTimeUs = node["min_prepare_time_us"].As<size_t>(minPrepareTimeUs);
	maxPrepareTimeUs = node["max_prepare_time_us"].As<size_t>(maxPrepareTimeUs);
	avgCommitTimeUs = node["avg_commit_time_us"].As<size_t>(avgCommitTimeUs);
	minCommitTimeUs = node["min_commit_time_us"].As<size_t>(minCommitTimeUs);
	maxCommitTimeUs = node["max_commit_time_us"].As<size_t>(maxCommitTimeUs);
	avgCopyTimeUs = node["avg_copy_time_us"].As<size_t>(avgCopyTimeUs);
	minCopyTimeUs = node["min_copy_time_us"].As<size_t>(minCopyTimeUs);
	maxCopyTimeUs = node["max_copy_time_us"].As<size_t>(maxCopyTimeUs);
}

void LRUCachePerfStat::GetJSON(JsonBuilder& builder) const {
	switch (state) {
		case State::DoesNotExist:
			return;
		case State::Inactive:
			builder.Put("is_active", false);
			break;
		case State::Active:
			builder.Put("is_active", true);
			break;
	}

	builder.Put("total_queries", TotalQueries());
	builder.Put("cache_hit_rate", HitRate());
}

uint64_t LRUCachePerfStat::TotalQueries() const noexcept { return hits + misses; }

double LRUCachePerfStat::HitRate() const noexcept {
	const auto tq = TotalQueries();
	return tq ? (double(hits) / double(tq)) : 0.0;
}

static constexpr std::string_view nsClusterOperationRoleToStr(ClusterOperationStatus::Role role) noexcept {
	switch (role) {
		case ClusterOperationStatus::Role::ClusterReplica:
			return "cluster_replica"sv;
		case ClusterOperationStatus::Role::SimpleReplica:
			return "simple_replica"sv;
		case ClusterOperationStatus::Role::None:
		default:
			return "none"sv;
	}
}

static constexpr ClusterOperationStatus::Role strToNsClusterOperationRole(std::string_view role) noexcept {
	if (role == "cluster_replica"sv) {
		return ClusterOperationStatus::Role::ClusterReplica;
	} else if (role == "simple_replica"sv) {
		return ClusterOperationStatus::Role::SimpleReplica;
	}
	return ClusterOperationStatus::Role::None;
}

void ClusterOperationStatus::GetJSON(WrSerializer& ser) const {
	JsonBuilder builder(ser);
	GetJSON(builder);
}

void ClusterOperationStatus::GetJSON(JsonBuilder& builder) const {
	builder.Put("leader_id", leaderId);
	builder.Put("role", nsClusterOperationRoleToStr(role));
	builder.Put("is_primary", isPrimary);
	if (sourceServerId >= 0) {
		builder.Put("source_server_id", sourceServerId);
	}
}

Error ClusterOperationStatus::FromJSON(std::span<char> json) {
	try {
		gason::JsonParser parser;
		FromJSON(parser.Parse(json));
	} catch (const gason::Exception& ex) {
		return Error(errParseJson, "ClusterOperationStatus: {}", ex.what());
	} catch (const Error& err) {
		return err;
	}
	return errOK;
}

void ClusterOperationStatus::FromJSON(const gason::JsonNode& root) {
	leaderId = root["leader_id"].As<int>();
	role = strToNsClusterOperationRole(root["role"].As<std::string_view>());
	isPrimary = root["is_primary"].As<bool>(true);
	// Older replication states used "server_id" for the external source.
	const auto& source{root["source_server_id"]};
	sourceServerId = (source.isEmpty() ? root["server_id"] : source).As<int>(-1, -1, lsn_t::kMaxServerIDValue);
}

void ReplicationStateV2::GetJSON(JsonBuilder& builder) const {
	builder.Put("last_lsn", int64_t(lastLsn));
	builder.Put("checksum", checksum);
	builder.Put("data_count", dataCount);
	builder.Put("ns_version", int64_t(nsVersion));
	auto clusterObj = builder.Object("cluster_status");
	clusterStatus.GetJSON(clusterObj);
}

void ReplicationStateV2::FromJSON(std::span<char> json) {
	try {
		gason::JsonParser parser;
		auto root = parser.Parse(json);
		lastLsn = lsn_t(root["last_lsn"].As<int64_t>());
		checksum = root["checksum"].As<uint64_t>();
		dataCount = root["data_count"].As<int64_t>();
		nsVersion = lsn_t(root["ns_version"].As<int64_t>());
		clusterStatus.FromJSON(root["cluster_status"]);
	} catch (const gason::Exception& ex) {
		throw Error(errParseJson, "ReplicationState: {}", ex.what());
	}
}

}  // namespace reindexer
