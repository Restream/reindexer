#pragma once

#include "core/ft/ftctx.h"
#include "core/idset/idsetcache.h"

namespace reindexer {

struct [[nodiscard]] FtIdSetCacheVal {
	FtIdSetCacheVal() noexcept = default;
	FtIdSetCacheVal(IdSetPlain::Ptr i, FtCtxData::Ptr c, size_t ctxSize) noexcept
		: ids(std::move(i)), ctx(std::move(c)), size_(IdSetHeapSize(ids) + ctxSize) {}
	size_t ApproximateHeapSize() const noexcept { return size_; }
	bool IsInitialized() const noexcept { return bool(ids); }

	IdSetPlain::Ptr ids;
	FtCtxData::Ptr ctx;

private:
	size_t size_ = 0;
};

using FtIdSetCache =
	LRUCache<LRUCacheImpl<IdSetCacheKey, FtIdSetCacheVal, IdSetCacheKey::Hash, IdSetCacheKey::Equal>, LRUWithAtomicPtr::No>;

}  // namespace reindexer
