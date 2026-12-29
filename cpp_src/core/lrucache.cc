#include <limits>
#include "core/ft/ftsetcashe.h"
#include "core/idset/idsetcache.h"
#include "core/nsselecter/joins/cache.h"
#include "core/querycache.h"
#include "tools/logger.h"

namespace reindexer {

constexpr size_t kElemSizeOverhead = 256;
constexpr uint32_t kMaxHitCountToCache = 1024;

template <typename V>
constexpr bool kRememberOversized = false;

// The merged IdSet for a key has a stable size until the index invalidates its cache.
template <>
constexpr bool kRememberOversized<IdSetCacheVal> = true;

template <typename K, typename V, typename HashT, typename EqualT>
LRUCacheImpl<K, V, HashT, EqualT>::LRUCacheImpl(size_t sizeLimit, uint32_t hitCount) noexcept
	: totalCacheSize_(0), cacheSizeLimit_(sizeLimit), hitCountToCache_(hitCount) {}

template <typename K, typename V, typename HashT, typename EqualT>
typename LRUCacheImpl<K, V, HashT, EqualT>::Iterator LRUCacheImpl<K, V, HashT, EqualT>::Get(const K& key, size_t* maxValueSize) {
	// Entry already contains V. Charge heap storage per entry, even when a result is shared.
	// The fixed overhead estimates the hash table, LRU node and allocation overhead.
	constexpr size_t kFixedSize = kElemSizeOverhead + sizeof(K) + sizeof(Entry);
	if (cacheSizeLimit_ < kFixedSize) [[unlikely]] {
		return Iterator();
	}

	lock_guard lk(lock_);

	auto [it, emplaced] = items_.try_emplace(key);
	if (emplaced) {
		// The pre-lock check covers only fixed costs. Insertion may copy borrowed strings,
		// so check the stored key before other threads can see the entry.
		const size_t keySize = it->first.HeapSize();
		if (keySize > cacheSizeLimit_ - kFixedSize) [[unlikely]] {
			items_.erase(it);
			return Iterator();
		}
		try {
			it->second.lruPos = lru_.insert(lru_.end(), &it->first);
		} catch (...) {
			items_.erase(it);
			throw;
		}
		const size_t baseSize = kFixedSize + keySize;
		if (!makeRoom(baseSize, it)) [[unlikely]] {
			return Iterator();
		}
		it->second.baseSize = baseSize;
		totalCacheSize_ += baseSize;
	} else if (kRememberOversized<V> && it->second.oversized) {
		touchOversized(it->second);
		return Iterator();
	} else if (std::next(it->second.lruPos) != lru_.end()) {
		lru_.splice(lru_.end(), lru_, it->second.lruPos, std::next(it->second.lruPos));
		it->second.lruPos = std::prev(lru_.end());
	}

	auto& hitCount = it->second.hitCount;
	if (hitCount < std::numeric_limits<uint32_t>::max()) {
		++hitCount;
	}
	if (hitCount < hitCountToCache_) {
		return Iterator();
	}
	++getCount_;
	if (maxValueSize) {
		*maxValueSize = cacheSizeLimit_ - it->second.baseSize;
	}
	return Iterator(true, it->second.val);
}

template <typename K, typename V, typename HashT, typename EqualT>
bool LRUCacheImpl<K, V, HashT, EqualT>::Put(const K& key, V&& v) {
	if (cacheSizeLimit_ == 0) [[unlikely]] {
		return false;
	}

	// Snapshot the value before taking the lock. Hits and evictions never walk its contents.
	const size_t valueSize = v.ApproximateHeapSize();
	lock_guard lk(lock_);
	auto it = items_.find(key);
	if (it == items_.end()) {
		return false;
	}

	auto& entry = it->second;
	if (valueSize > cacheSizeLimit_ - entry.baseSize) [[unlikely]] {
		if (!entry.val.IsInitialized()) {
			if constexpr (kRememberOversized<V>) {
				touchOversized(entry);
			} else {
				erase(it);
			}
		}
		return false;
	}
	if (kRememberOversized<V> && entry.oversized) {
		// A delayed, fitting Put must not evict its own negative entry while making room.
		forgetOversized(entry);
		lru_.splice(lru_.end(), lru_, entry.lruPos);
	}
	const bool stored = valueSize <= entry.valueSize || makeRoom(valueSize - entry.valueSize, it);
	if (stored) {
		totalCacheSize_ -= entry.valueSize;
		entry.val = std::move(v);
		entry.valueSize = valueSize;
		totalCacheSize_ += valueSize;
	}
	++putCount_;

	if (putCount_ * 16 > getCount_ && eraseCount_) [[unlikely]] {
		logFmt(LogWarning, "LRU cache invalidates too fast eraseCount={},putCount={},getCount={},hitCountToCache={}", eraseCount_,
			   putCount_, getCount_, hitCountToCache_);
		eraseCount_ = 0;
		hitCountToCache_ = hitCountToCache_ ? std::min(hitCountToCache_ * 2, kMaxHitCountToCache) : 2;
		putCount_ = 0;
		getCount_ = 0;
	}
	return stored;
}

template <typename K, typename V, typename HashT, typename EqualT>
void LRUCacheImpl<K, V, HashT, EqualT>::touchOversized(Entry& entry) noexcept {
	if (entry.lruPos != lastOversized_) {
		const auto pos = lastOversized_ == lru_.end() ? lru_.begin() : std::next(lastOversized_);
		lru_.splice(pos, lru_, entry.lruPos);
		lastOversized_ = entry.lruPos;
		entry.oversized = true;
	}
}

template <typename K, typename V, typename HashT, typename EqualT>
void LRUCacheImpl<K, V, HashT, EqualT>::forgetOversized(Entry& entry) noexcept {
	if (entry.lruPos == lastOversized_) {
		lastOversized_ = entry.lruPos == lru_.begin() ? lru_.end() : std::prev(entry.lruPos);
	}
	entry.oversized = false;
}

template <typename K, typename V, typename HashT, typename EqualT>
void LRUCacheImpl<K, V, HashT, EqualT>::erase(typename Items::iterator it) {
	const auto& entry = it->second;
	assertrx_dbg(totalCacheSize_ >= entry.baseSize + entry.valueSize);
	totalCacheSize_ -= entry.baseSize + entry.valueSize;
	lru_.erase(entry.lruPos);
	items_.erase(it);
}

template <typename K, typename V, typename HashT, typename EqualT>
bool LRUCacheImpl<K, V, HashT, EqualT>::makeRoom(size_t bytes, typename Items::iterator target) {
	while (bytes > cacheSizeLimit_ - totalCacheSize_) {
		auto oldest = items_.find(*lru_.front());
		assertrx_throw(oldest != items_.end());
		// Other Gets may have made this entry the least recently used since the caller's Get.
		const bool evictTarget = oldest == target;
		if (kRememberOversized<V> && oldest->second.oversized) {
			forgetOversized(oldest->second);
		} else {
			++eraseCount_;
		}
		erase(oldest);
		if (evictTarget) {
			return false;
		}
	}
	return true;
}

template <typename K, typename V, typename HashT, typename EqualT>
void LRUCacheImpl<K, V, HashT, EqualT>::clearAll() {
	totalCacheSize_ = 0;
	Items().swap(items_);
	LRUList().swap(lru_);
	lastOversized_ = lru_.end();
	getCount_ = 0;
	putCount_ = 0;
	eraseCount_ = 0;
}

template <typename K, typename V, typename HashT, typename EqualT>
LRUCacheMemStat LRUCacheImpl<K, V, HashT, EqualT>::GetMemStat() const {
	LRUCacheMemStat ret;

	lock_guard lk(lock_);
	ret.totalSize = totalCacheSize_;
	ret.itemsCount = items_.size();
	// for (auto &item : items_) {
	// 	if (item.second.val.Empty()) ret.emptyCount++;
	// }

	ret.hitCountLimit = hitCountToCache_;

	return ret;
}

template <typename K, typename V, typename HashT, typename EqualT>
void LRUCacheImpl<K, V, HashT, EqualT>::Clear() {
	lock_guard lk(lock_);
	clearAll();
}

template class LRUCacheImpl<IdSetCacheKey, IdSetCacheVal, IdSetCacheKey::Hash, IdSetCacheKey::Equal>;
template class LRUCacheImpl<IdSetCacheKey, FtIdSetCacheVal, IdSetCacheKey::Hash, IdSetCacheKey::Equal>;
template class LRUCacheImpl<QueryCacheKey, QueryCountCacheVal, HashQueryCacheKey, EqQueryCacheKey>;
template class LRUCacheImpl<joins::CacheKey, joins::CacheVal, joins::hash_cache_key, joins::equal_cache_key>;

}  // namespace reindexer
