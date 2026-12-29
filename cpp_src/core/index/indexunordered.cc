#include "indexunordered.h"
#include <tuple>
#include "core/dbconfig.h"
#include "core/definitions/indexdef.h"
#include "core/formatters/id_type_fmt.h"
#include "core/index/string_map.h"
#include "core/namespace/namespacestat.h"
#include "core/payload/condition_comparison.h"
#include "core/rdxcontext.h"
#include "rtree/greenesplitter.h"
#include "rtree/linearsplitter.h"
#include "rtree/quadraticsplitter.h"
#include "rtree/rstarsplitter.h"
#include "rtree/rtree.h"
#include "tools/errors.h"
#include "tools/logger.h"
#include "tools/scope_guard.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer {

template <typename Map>
concept has_fused_find_or_insert = requires(Map map, typename Map::key_type key) {
	{
		map.find_or_insert(key, [] {})
	};
};

template <typename T>
IndexUnordered<T>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
								  const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {
	static_assert(!(is_str_map_v<T> || is_payload_map_v<T>));
}

template <>
IndexUnordered<str_map<Index::KeyEntryPK>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
														   const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<str_map<Index::KeyEntryPlain>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
															  const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<str_map<Index::KeyEntry>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
														 const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_str_map<Index::KeyEntryPK>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
																	 const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_str_map<Index::KeyEntry>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
																   const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_str_map<Index::KeyEntryPlain>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
																		const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(idef.Opts().collateOpts_),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_payload_map<Index::KeyEntryPK>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType,
																		 FieldsSet&& fields, const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_payload_map<Index::KeyEntry>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
																	   const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<unordered_payload_map<Index::KeyEntryPlain>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType,
																			FieldsSet&& fields, const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<payload_map<Index::KeyEntry>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
															 const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<payload_map<Index::KeyEntryPlain>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
																  const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <>
IndexUnordered<payload_map<Index::KeyEntryPK>>::IndexUnordered(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
															   const NamespaceCacheConfigData& cacheCfg)
	: Base(idef, std::move(payloadType), std::move(fields)),
	  idx_map(PayloadType{Base::GetPayloadType()}, FieldsSet{Base::Fields()}),
	  cacheMaxSize_(cacheCfg.idxIdsetCacheSize),
	  hitsToCache_(cacheCfg.idxIdsetHitsToCache) {}

template <typename T>
bool IndexUnordered<T>::HoldsStrings() const noexcept {
	return is_str_map_v<T>;
}

template <typename T>
IndexUnordered<T>::IndexUnordered(const IndexUnordered& other, IndexCloneKind kind)
	: Base(other, kind),
	  idx_map(other.idx_map),
	  cacheMaxSize_(other.cacheMaxSize_),
	  hitsToCache_(other.hitsToCache_),
	  empty_ids_(other.empty_ids_),
	  tracker_(other.tracker_),
	  pkSortedIds_(kind == IndexCloneKind::Snapshot ? other.pkSortedIds_ : std::vector<std::vector<IdType>>(this->sortedIdxCount_)),
	  idsetPlainSizeBytes_(idsetPlainSizeBytesForClone(other, kind)) {}

template <typename key_type>
size_t heap_size(const key_type& /*kt*/) {
	return 0;
}

template <>
size_t heap_size<key_string>(const key_string& kt) {
	return kt.heap_size();
}

struct [[nodiscard]] DeepClean {
	template <typename T>
	void operator()(T& v) const {
		free_node(v.first);
		free_node(v.second);
	}

	template <typename T>
	void free_node(T& v) const {
		if constexpr (!std::is_const_v<T>) {
			v = T{};
		}
	}
};

template <typename T>
void IndexUnordered<T>::addMemStat(typename T::iterator it) noexcept {
	idsetPlainSizeBytes_.fetch_add(int64_t(sizeof(typename T::value_type) + it->second.Unsorted().PlainHeapSize()),
								   std::memory_order_relaxed);
	this->memStat_.idsetBTreeSize += it->second.Unsorted().BTreeHeapSize();
	this->memStat_.dataSize += heap_size(it->first);
}

template <typename T>
void IndexUnordered<T>::delMemStat(typename T::iterator it) noexcept {
	const int64_t delta = int64_t(sizeof(typename T::value_type) + it->second.Unsorted().PlainHeapSize());
	[[maybe_unused]] const auto prev = idsetPlainSizeBytes_.fetch_sub(delta, std::memory_order_relaxed);
	assertrx_dbg(prev >= delta);
	this->memStat_.idsetBTreeSize -= it->second.Unsorted().BTreeHeapSize();
	this->memStat_.dataSize -= heap_size(it->first);
}

template <typename Map>
void IndexUnordered<Map>::rethrowDuplicatedPKError(const Variant& key, const DuplicatedItemIDError& origErr) {
	Error newErr;
	try {
		WrSerializer wrser;
		wrser << "Can't insert item in PK index, duplicate key - ";
		key.Dump(wrser, this->GetPayloadType(), this->Fields(), CheckIsStringPrintable::No);
		newErr = Error(errLogic, wrser.Slice());
	} catch (...) {
		assertrx_dbg(false);
		throw origErr;
	}
	throw DuplicatedItemIDError(origErr.ID(), std::move(newErr));
}

template <typename T>
Variant IndexUnordered<T>::Upsert(const Variant& key, IdType id, bool& clearCache) {
	try {
		assertrx_dbg(!this->IsFulltext());
		// reset cache
		if (key.IsNullValue()) {
			assertrx_dbg(this->Opts().IsSparse() || this->Opts().IsArray());
			if (this->empty_ids_.Unsorted().Add(id, this->sortedIdxCount_)) {
				cache_.ResetImpl();
				clearCache = true;
				this->isBuilt_ = false;
			}
			// Return invalid ref
			return Variant();
		}

		auto [keyIt, inserted] = findOrInsert(key);
		if (!inserted) {
			refreshCompositeKeyImpl(key, keyIt);
			delMemStat(keyIt);
		}
		const auto memStatGuard = MakeScopeGuard([this, &keyIt]() noexcept { addMemStat(keyIt); });

		if (keyIt->second.Unsorted().Add(id, this->sortedIdxCount_)) {
			cache_.ResetImpl();
			clearCache = true;
			this->isBuilt_ = false;
		}
		this->tracker_.markUpdated(this->idx_map, keyIt);

		if constexpr (std::is_same_v<StoreIndexKeyType<T>, key_string>) {
			return (IndexStore<StoreIndexKeyType<T>>::shouldHoldOriginalValueInStrMap() && static_cast<ref_type>(key) != keyIt->first)
					   ? IndexStore<StoreIndexKeyType<T>>::Upsert(key, id, clearCache)
					   : IndexStore<StoreIndexKeyType<T>>::Upsert(Variant{keyIt->first}, id, clearCache);
		}
		return IndexStore<StoreIndexKeyType<T>>::Upsert(Variant{keyIt->first}, id, clearCache);
	} catch (const DuplicatedItemIDError& dupPkErr) {
		rethrowDuplicatedPKError(key, dupPkErr);
	}
}

template <typename T>
void IndexUnordered<T>::Delete(const Variant& key, IdType id, MustExist mustExist, StringsHolder& strHolder, bool& clearCache) {
	assertrx(!this->IsFulltext());
	if (key.IsNullValue()) {
		std::ignore = this->empty_ids_.Unsorted().Erase(id);
		this->isBuilt_ = false;
		cache_.ResetImpl();
		clearCache = true;
		return;
	}

	typename T::iterator keyIt = this->idx_map.find(static_cast<ref_type>(key));
	[[maybe_unused]] int delcnt = 0;
	if (keyIt != idx_map.end()) {
		delMemStat(keyIt);
		delcnt = keyIt->second.Unsorted().Erase(id);
		this->isBuilt_ = false;
		cache_.ResetImpl();
		clearCache = true;
	}
	assertf(!mustExist || delcnt || this->Opts().IsArray(), "Delete non-existing id from index '{}' id={}, key={} ({})", this->name_, id,
			key.AsSingleString(this->payloadType_, this->Fields()),
			keyIt == idx_map.end() ? "<missing>" : Variant{keyIt->first}.AsSingleString(this->payloadType_, this->Fields()));
	if (keyIt != idx_map.end()) {
		if (keyIt->second.Unsorted().IsEmpty()) {
			this->tracker_.markDeleted(keyIt);
			if constexpr (is_str_map_v<T>) {
				idx_map.template erase<StringMapEntryCleaner<true>>(
					keyIt, {strHolder, this->KeyType().template Is<KeyValueType::String>() && this->opts_.GetCollateMode() == CollateNone});
			} else {
				(void)idx_map.template erase<DeepClean>(keyIt);
			}
		} else {
			addMemStat(keyIt);
			this->tracker_.markUpdated(this->idx_map, keyIt);
		}
	}

	// Duplicate or collate-equivalent array elements share one ID entry in idx_map.
	// Release each occurrence from the string store even after the search key is gone.
	IndexStore<StoreIndexKeyType<T>>::Delete(key, id, mustExist, strHolder, clearCache);
}

template <typename T>
bool IndexUnordered<T>::RefreshCompositeKey(const Variant& key, IdType /*id*/) noexcept {
	assertrx_dbg(IsComposite(this->Type()));
	if constexpr (is_payload_map_v<T>) {
		// This implementation updates existing pointer in composite index after PayloadValue update
		typename T::iterator keyIt = idx_map.end();
		try {
			keyIt = idx_map.find(static_cast<ref_type>(key));
		} catch (std::exception&) {
			// Supporess clang-tidy warning. Never expect exceptions here
			std::terminate();
		}

		if (keyIt == idx_map.end()) {
			assertrx_dbg(false);
			return false;
		}

		delMemStat(keyIt);

		refreshCompositeKeyImpl(key, keyIt);

		addMemStat(keyIt);
		cache_.ResetImpl();
		return true;
	} else {
		(void)key;
	}
	return false;
}

#if REINDEX_WITH_STRHOLDER_CHECKS
template <typename IdSetT>
bool ownedStringIdSetContains(const void* ids, IdType id) noexcept {
	return static_cast<const IdSetT*>(ids)->Find(id);
}

template <typename T>
void IndexUnordered<T>::CollectOwnedStringPtrs(Index::OwnedStringPtrCollector& collector) const {
	if constexpr (is_str_map_v<T>) {
		using IdSetT = typename T::mapped_type::IdSetType;
		for (auto it = idx_map.begin(), end = idx_map.end(); it != end; ++it) {
			collector.Add(it->first.get(), &it->second.Unsorted(), &ownedStringIdSetContains<IdSetT>);
		}
	}
	Base::CollectOwnedStringPtrs(collector);
}
#endif	// REINDEX_WITH_STRHOLDER_CHECKS

// WARNING: 'keys' is a key for LRUCache and in some cases (for ordered indexes, for example) can contain values,
// which are not correspond to the initial values from queries conditions
template <typename T>
bool IndexUnordered<T>::tryIdsetCache(const VariantArray& keys, CondType condition, SortType sortId,
									  const std::function<bool(SelectKeyResult&, size_t&)>& selector, SelectKeyResult& res) {
	size_t idsCount;
	if (!cache_.IsActive() || IsComposite(this->Type())) {
		selector(res, idsCount);
		return false;
	}

	bool scanWin = false;
	IdSetCacheKey ckey{keys, condition, sortId};
	auto cached = cache_.Get(ckey);
	if (cached.valid) {
		if (!cached.val.IsInitialized()) {
			scanWin = selector(res, idsCount);
			if (!scanWin) {
				// Do not use generic sort, when expecting duplicates in the id sets
				const bool useGenericSort =
					res.deferedExplicitSort && !(this->opts_.IsArray() && (condition == CondEq || condition == CondSet));
				std::ignore = cache_.Put(
					ckey, res.MergeIdsets(SelectKeyResult::MergeOptions{.genericSort = useGenericSort, .shrinkResult = true}, idsCount));
			}
		} else {
			res.emplace_back(std::move(cached.val.ids));
			res.MarkCached();
		}
	} else {
		scanWin = selector(res, idsCount);
	}
	return scanWin;
}

template <typename T>
SelectKeyResults IndexUnordered<T>::SelectKey(const VariantArray& keys, CondType condition, SortType sortId,
											  const Index::SelectContext& selectCtx, const RdxContext& rdxCtx) {
	const auto indexWard(rdxCtx.BeforeIndexWork());

	if (selectCtx.opts.forceComparator || (sortId && !this->IsSupportSortedIdsBuild())) {
		return Base::SelectKey(keys, condition, sortId, selectCtx, rdxCtx);
	}

	SelectKeyResult res;
	const auto findKey = [this](const Variant& key) {
		if constexpr (std::is_same_v<T, unordered_payload_map<typename T::mapped_type>>) {
			if (PayloadHasNaN(ConstPayload{this->GetPayloadType(), static_cast<ref_type>(key)}, this->Fields())) {
				return this->idx_map.end();
			}
		}
		return this->idx_map.find(static_cast<ref_type>(key));
	};

	switch (condition) {
		case CondEmpty:
			if (!this->opts_.IsArray() && !this->opts_.IsSparse()) {
				throw Error(errParams, "The 'is NULL' condition is supported only by 'sparse' or 'array' indexes");
			}
			res.emplace_back(this->empty_ids_, SortedIDsCtx{sortId, getExternalSortedIds()});
			break;
		// Get set of keys or single key
		case CondEq:
		case CondSet: {
			assertrx_throw(std::none_of(keys.cbegin(), keys.cend(), [](const auto& key) noexcept { return key.IsNullValue(); }));

			struct {
				T* i_map;
				const VariantArray& keys;
				const decltype(findKey)& lookup;
				SortType sortId;
				Index::SelectOpts opts;
				IsSparse isSparse;
				bool selectorWasSkipped;
			} ctx = {.i_map = &this->idx_map,
					 .keys = keys,
					 .lookup = findKey,
					 .sortId = sortId,
					 .opts = selectCtx.opts,
					 .isSparse = this->opts_.IsSparse(),
					 .selectorWasSkipped = false};
			// should return true, if fallback to comparator required
			auto selector = [&ctx, this](SelectKeyResult& res, size_t& idsCount) -> bool {
				idsCount = 0;
				// Skip this index if there are some other indexes with potentially higher selectivity
				if (!ctx.opts.distinct && ctx.keys.size() > 1 && 8 * ctx.keys.size() > size_t(ctx.opts.maxIterations) &&
					ctx.opts.itemsCountInNamespace) {
					ctx.selectorWasSkipped = true;
					return true;
				}
				std::optional<fast_hash_set<uintptr_t>> dedupSet;
				if (ctx.opts.distinct && ctx.keys.size() > 1) {
					dedupSet.emplace(ctx.keys.size());
				}
				res.reserve(ctx.keys.size());
				for (const auto& key : ctx.keys) {
					auto keyIt = ctx.lookup(key);
					if (keyIt != ctx.i_map->end()) {
						if (dedupSet.has_value()) {
							auto res = dedupSet->emplace(uintptr_t(&(keyIt->second)));
							if (!res.second) [[unlikely]] {
								continue;
							}
						}
						res.emplace_back(keyIt->second, SortedIDsCtx{ctx.sortId, getExternalSortedIds()});
						idsCount += keyIt->second.Unsorted().Size();
					}
				}

				res.deferedExplicitSort = SelectKeyResult::IsGenericSortRecommended(res.size(), idsCount, idsCount);

				// avoid comparator for sparse index
				if (ctx.isSparse || !ctx.opts.itemsCountInNamespace) {
					return false;
				}
				// Check selectivity:
				// if ids count too much (more than kMaxSelectivityPercentForIdset of namespace),
				// and index not optimized, or we have >4 other conditions
				return res.size() > 1u && ((2 * idsCount > size_t(ctx.opts.maxIterations)) ||
										   (100u * idsCount / ctx.opts.itemsCountInNamespace > kMaxSelectivityPercentForIdset));
			};

			bool scanWin = false;
			// Get from cache
			if (!selectCtx.opts.distinct && !selectCtx.opts.disableIdSetCache && keys.size() > 1) {
				scanWin = tryIdsetCache(keys, condition, sortId, std::move(selector), res);
			} else {
				size_t idsCount;
				scanWin = selector(res, idsCount);
			}

			if ((scanWin || ctx.selectorWasSkipped) && !selectCtx.opts.distinct) {
				// fallback to comparator, due to expensive idset
				return Base::SelectKey(keys, condition, sortId, selectCtx, rdxCtx);
			}
		} break;
		case CondAllSet: {
			// Get set of key, where all request keys are present
			SelectKeyResults rslts;
			for (const auto& key : keys) {
				assertrx_dbg(!key.IsNullValue());
				SelectKeyResult res1;
				auto keyIt = findKey(key.convert(this->KeyType()));
				if (keyIt == this->idx_map.end()) {
					rslts.Clear();
					rslts.EmplaceBack(std::move(res1));
					return rslts;
				}
				res1.emplace_back(keyIt->second, SortedIDsCtx{sortId, getExternalSortedIds()});
				rslts.EmplaceBack(std::move(res1));
			}
			return rslts;
		}

		case CondAny:
			if (selectCtx.opts.distinct &&
				size_t(this->idx_map.size()) < kMaxExplicitBtreeKeyCountDistinct) {	 // TODO change to more clever condition
				// Get set of any keys
				res.reserve(this->idx_map.size());
				for (auto& keyIt : this->idx_map) {
					res.emplace_back(keyIt.second, SortedIDsCtx{sortId, getExternalSortedIds()});
				}
				break;
			}  // else fallthrough
		case CondGe:
		case CondLe:
		case CondRange:
		case CondGt:
		case CondLt:
		case CondLike:
			return Base::SelectKey(keys, condition, sortId, selectCtx, rdxCtx);
		case CondDWithin:
		case CondKnn:
			throw Error(errQueryExec, "{} query on index '{}'", CondTypeToStrShort(condition), this->name_);
	}

	return SelectKeyResults(std::move(res));
}

template <typename T>
WasCanceled IndexUnordered<T>::Commit(const index::ICancelable& cancelable) {
	this->empty_ids_.Unsorted().Commit(this->sortedIdxCount_);

	if (!cache_.IsActive()) {
		cache_.Reinitialize(cacheMaxSize_, hitsToCache_);
	}

	if (!tracker_.isUpdated()) {
		return WasCanceled_False;
	}

	RX_RETURN_IF_CANCELED(cancelable);

	logFmt(LogTrace, "IndexUnordered::Commit ({}) {} uniq keys, {} empty, {}", this->name_, this->idx_map.size(),
		   this->empty_ids_.Unsorted().Size(), tracker_.isCompleteUpdated() ? "complete" : "partial");

	int64_t plainDelta = 0;
	const auto flushGuard = MakeScopeGuard([this, &plainDelta] { idsetPlainSizeBytes_.fetch_add(plainDelta, std::memory_order_relaxed); });
	if (tracker_.isCompleteUpdated()) {
		size_t handledCounter = 0;
		for (auto& keyIt : this->idx_map) {
			if (handledCounter >= index::kCancelCheckFrequency) {
				RX_RETURN_IF_CANCELED(cancelable);
				handledCounter = 0;
			}

			const size_t oldPlain = keyIt.second.Unsorted().PlainHeapSize();
			keyIt.second.Unsorted().Commit(this->sortedIdxCount_);
			assertrx(keyIt.second.Unsorted().Size());
			plainDelta += int64_t(keyIt.second.Unsorted().PlainHeapSize()) - int64_t(oldPlain);

			handledCounter += keyIt.second.Unsorted().Size();
		}
	} else {
		tracker_.commitUpdated(idx_map, this->sortedIdxCount_, plainDelta);
	}
	tracker_.clear();
	return WasCanceled_False;
}

template <typename T>
WasCanceled IndexUnordered<T>::UpdateSortedIds(const index::IUpdateSortedContext& ctx, const index::ICancelable& cancelable) {
	logFmt(LogTrace, "IndexUnordered::UpdateSortedIds ({}) {} uniq keys, {} empty", this->name_, this->idx_map.size(),
		   this->empty_ids_.Unsorted().Size());

	assertrx_dbg(IsSupportSortedIdsBuild());

	RX_RETURN_IF_CANCELED(cancelable);

	if constexpr (isPK) {
		// PK stores sorted IDs in separated vector
		const auto curSortId = ctx.GetCurSortId();
		const auto& ids2Sorts = ctx.Ids2Sorts();
		assertrx_dbg(curSortId <= pkSortedIds_.size());
		auto& pkSortedIds = pkSortedIds_[curSortId - 1];
		const size_t oldCapacity = pkSortedIds.capacity();
		const size_t newSize = ids2Sorts.size();
		pkSortedIds.reserve(newSize);
		pkSortedIds.resize(newSize);
		pkSortedIds.shrink_to_fit();
		idsetPlainSizeBytes_.fetch_add(int64_t(pkSortedIds.capacity() * sizeof(IdType)) - int64_t(oldCapacity * sizeof(IdType)),
									   std::memory_order_relaxed);

		static_assert(sizeof(IdType) == sizeof(SortType));
		for (size_t pos = 0; pos < newSize;) {
			RX_RETURN_IF_CANCELED(cancelable);
			const size_t end = std::min(pos + index::kCancelCheckFrequency, newSize);
			for (; pos < end; ++pos) {
				pkSortedIds[pos] = IdType::FromNumber(static_cast<IdType::UnderlyingType>(ids2Sorts[pos]));
			}
		}
	} else {
		size_t handledCounter = 0;
		// Other indexes store sorted IDs inside ID sets
		for (auto& keyIt : this->idx_map) {
			if (handledCounter >= index::kCancelCheckFrequency) {
				RX_RETURN_IF_CANCELED(cancelable);
				handledCounter = 0;
			}

			keyIt.second.UpdateSortedIds(ctx);

			handledCounter += keyIt.second.Unsorted().Size();
		}
	}
	this->empty_ids_.UpdateSortedIds(ctx);
	return WasCanceled_False;
}

template <typename T>
void IndexUnordered<T>::SetSortedIdxCount(unsigned sortedIdxCount) {
	if (this->sortedIdxCount_ != sortedIdxCount) {
		int64_t plainDelta = 0;
		const auto flushGuard =
			MakeScopeGuard([this, &plainDelta] { idsetPlainSizeBytes_.fetch_add(plainDelta, std::memory_order_relaxed); });
		for (auto& keyIt : idx_map) {
			const size_t oldPlain = keyIt.second.Unsorted().PlainHeapSize();
			keyIt.second.Unsorted().OnSortedIndexCountChanged(sortedIdxCount);
			plainDelta += int64_t(keyIt.second.Unsorted().PlainHeapSize()) - int64_t(oldPlain);
		}
		empty_ids_.Unsorted().OnSortedIndexCountChanged(sortedIdxCount);

		if constexpr (isPK) {
			size_t oldTotalCapacity = 0;
			for (auto& sIds : pkSortedIds_) {
				oldTotalCapacity += sIds.capacity();
			}
			pkSortedIds_.resize(sortedIdxCount);
			pkSortedIds_.shrink_to_fit();
			size_t newTotalCapacity = 0;
			for (auto& sIds : pkSortedIds_) {
				sIds.resize(0);
				newTotalCapacity += sIds.capacity();
			}
			plainDelta += int64_t(newTotalCapacity * sizeof(IdType)) - int64_t(oldTotalCapacity * sizeof(IdType));
		}
		this->sortedIdxCount_ = sortedIdxCount;
	}
}

template <typename T>
IndexPerfStat IndexUnordered<T>::GetIndexPerfStat() {
	auto stats = Base::GetIndexPerfStat();
	stats.cache = cache_.GetPerfStat();
	return stats;
}

template <typename T>
void IndexUnordered<T>::ResetIndexPerfStat() {
	Base::ResetIndexPerfStat();
	cache_.ResetPerfStat();
}

template <typename T>
IndexMemStat IndexUnordered<T>::GetMemStat(const RdxContext& ctx) const {
	IndexMemStat ret = Base::GetMemStat(ctx);
	ret.uniqKeysCount = idx_map.size() + int(!empty_ids_.Unsorted().IsEmpty());
	ret.idsetCache = cache_.GetMemStat();
	ret.trackedUpdatesCount = tracker_.updatesSize();
	ret.trackedUpdatesBuckets = tracker_.updatesBuckets();
	ret.trackedUpdatesSize = tracker_.allocated();
	ret.trackedUpdatesOverflow = tracker_.overflow();
	const auto plainSize = idsetPlainSizeBytes_.load(std::memory_order_relaxed);
	assertrx_dbg(plainSize >= 0);
	ret.idsetPlainSize = size_t(plainSize);
	return ret;
}

template <typename T>
void IndexUnordered<T>::refreshCompositeKeyImpl(const Variant& key, typename T::iterator& keyIt) noexcept {
	if constexpr (is_payload_map_v<T>) {
#ifdef RX_WITH_STDLIB_DEBUG
		const hash_composite hashF(this->GetPayloadType(), this->Fields());
		assertrx_dbg(hashF(keyIt->first) == hashF(static_cast<const PayloadValue&>(key)));
		const equal_composite equalF(this->GetPayloadType(), this->Fields());
		assertrx_dbg(equalF(keyIt->first, static_cast<const PayloadValue&>(key)));
		const less_composite lessF(PayloadType(this->GetPayloadType()), FieldsSet(this->Fields()));
		assertrx_dbg(!lessF(keyIt->first, static_cast<const PayloadValue&>(key)));
		assertrx_dbg(!lessF(static_cast<const PayloadValue&>(key), keyIt->first));
#endif	// RX_WITH_STDLIB_DEBUG

		auto& newKey = static_cast<const PayloadValue&>(key);
		this->tracker_.refreshKey(keyIt->first, static_cast<const PayloadValue&>(key));
		if constexpr (std::is_same_v<typename T::key_type, PayloadValueWithHash>) {
			const_cast<PayloadValueWithHash&>(keyIt->first) =
				PayloadValueWithHash(PayloadValue(newKey), this->payloadType_, this->Fields());

		} else {
			const_cast<PayloadValue&>(keyIt->first) = newKey;
		}
	} else {
		(void)key;
		(void)keyIt;
	}
}

template <typename T>
template <typename S>
void IndexUnordered<T>::dump(S& os, std::string_view step, std::string_view offset) const {
	std::string newOffset{offset};
	newOffset += step;
	os << "{\n" << newOffset << "<IndexStore>: ";
	Base::Dump(os, step, newOffset);
	os << ",\n" << newOffset << "idx_map: {";
	if (!idx_map.empty()) {
		std::string secondOffset{newOffset};
		secondOffset += step;
		for (auto b = idx_map.begin(), it = b, e = idx_map.end(); it != e; ++it) {
			if (it != b) {
				os << ',';
			}
			os << '\n' << secondOffset << '{' << it->first << ": ";
			it->second.Dump(os, step, secondOffset);
			os << '}';
		}
		os << '\n' << newOffset;
	}
	os << "},\n" << newOffset << "cache: ";
	cache_.Dump(os, step, newOffset);
	os << ",\n" << newOffset << "empty_ids: ";
	empty_ids_.Dump(os, step, newOffset);
	os << "\n" << offset << '}';
}

template <typename T>
RX_ALWAYS_INLINE std::pair<typename T::iterator, bool> IndexUnordered<T>::findOrInsert(const Variant& key) {
	const ref_type refKey = static_cast<ref_type>(key);
	if constexpr (has_fused_find_or_insert<T>) {
		return this->idx_map.find_or_insert(refKey,
											[&key]() noexcept(noexcept(static_cast<key_type>(key))) { return static_cast<key_type>(key); });
	} else {
		auto keyIt = this->idx_map.find(refKey);
		if (keyIt == this->idx_map.end()) {
			return {this->idx_map.insert({static_cast<key_type>(key), typename T::mapped_type()}).first, true};
		}
		return {keyIt, false};
	}
}

template <typename T>
void IndexUnordered<T>::AddDestroyTask(tsl::detail_sparse_hash::ThreadTaskQueue& q) {
	if constexpr (Base::template HasAddTask<decltype(idx_map)>::value) {
		idx_map.add_destroy_task(&q);
	}
	(void)q;
}

template <typename T>
void IndexUnordered<T>::ReconfigureCache(const NamespaceCacheConfigData& cacheCfg) {
	if (cacheMaxSize_ != cacheCfg.idxIdsetCacheSize || hitsToCache_ != cacheCfg.idxIdsetHitsToCache) {
		cacheMaxSize_ = cacheCfg.idxIdsetCacheSize;
		hitsToCache_ = cacheCfg.idxIdsetHitsToCache;
		if (cache_.IsActive()) {
			cache_.Reinitialize(cacheMaxSize_, hitsToCache_);
		}
	}
}

template <typename T>
concept HasDumpStats = requires(T t, std::vector<char>& stats) { t.dumpStats(stats); };

template <typename T>
concept HasCheckStatsCorrectness = requires(T t, const std::vector<char>& stats) { t.checkStatsCorrectness(stats); };

template <typename T>
concept HasReserveFromStats = requires(T t, const std::vector<char>& stats) { t.reserveFromStats(stats); };

static_assert(HasDumpStats<unordered_payload_map<Index::KeyEntry>>);
static_assert(HasCheckStatsCorrectness<unordered_payload_map<Index::KeyEntry>>);
static_assert(HasReserveFromStats<unordered_payload_map<Index::KeyEntry>>);
static_assert(HasDumpStats<unordered_str_map<Index::KeyEntry>>);
static_assert(HasCheckStatsCorrectness<unordered_str_map<Index::KeyEntry>>);
static_assert(HasReserveFromStats<unordered_str_map<Index::KeyEntry>>);

template <typename T>
void IndexUnordered<T>::HashTablesStats(std::vector<char>& stats) const {
	if constexpr (HasDumpStats<T>) {
		idx_map.dumpStats(stats);
	} else {
		(void)stats;
	}
}

template <typename T>
void IndexUnordered<T>::ReserveHashTables(const std::vector<char>& stats) {
	if (stats.empty()) {
		return;
	}

	if constexpr (HasCheckStatsCorrectness<T> && HasReserveFromStats<T>) {
		if (!idx_map.checkStatsCorrectness(stats)) {
			logFmt(LogError, "IndexUnordered::ReserveHashTables ({}), skipping incorrect stats", this->name_);
			return;
		}
		idx_map.reserveFromStats(stats);
	}
}

template <typename KeyEntryT>
static std::unique_ptr<Index> IndexUnordered_New(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
												 const NamespaceCacheConfigData& cacheCfg) {
	switch (idef.IndexType()) {
		case IndexIntHash:
			return std::make_unique<IndexUnordered<unordered_number_map<int, KeyEntryT>>>(idef, std::move(payloadType), std::move(fields),
																						  cacheCfg);
		case IndexInt64Hash:
			return std::make_unique<IndexUnordered<unordered_number_map<int64_t, KeyEntryT>>>(idef, std::move(payloadType),
																							  std::move(fields), cacheCfg);
		case IndexStrHash:
			return std::make_unique<IndexUnordered<unordered_str_map<KeyEntryT>>>(idef, std::move(payloadType), std::move(fields),
																				  cacheCfg);
		case IndexCompositeHash:
			return std::make_unique<IndexUnordered<unordered_payload_map<KeyEntryT>>>(idef, std::move(payloadType), std::move(fields),
																					  cacheCfg);
		case IndexStrBTree:
		case IndexIntBTree:
		case IndexInt64BTree:
		case IndexDoubleBTree:
		case IndexFastFT:
		case IndexCompositeBTree:
		case IndexCompositeFastFT:
		case IndexBool:
		case IndexIntStore:
		case IndexInt64Store:
		case IndexStrStore:
		case IndexDoubleStore:
		case IndexTtl:
		case IndexRTree:
		case IndexUuidHash:
		case IndexUuidStore:
		case IndexHnsw:
		case IndexVectorBruteforce:
		case IndexIvf:
		case IndexDummy:
			break;
	}
	throw_as_assert;
}

// NOLINTBEGIN(*cplusplus.NewDeleteLeaks)
std::unique_ptr<Index> IndexUnordered_New(const IndexDef& idef, PayloadType&& payloadType, FieldsSet&& fields,
										  const NamespaceCacheConfigData& cacheCfg) {
	if (idef.Opts().IsPK()) {
		return IndexUnordered_New<Index::KeyEntryPK>(idef, std::move(payloadType), std::move(fields), cacheCfg);
	}

	return idef.Opts().IsDense() ? IndexUnordered_New<Index::KeyEntryPlain>(idef, std::move(payloadType), std::move(fields), cacheCfg)
								 : IndexUnordered_New<Index::KeyEntry>(idef, std::move(payloadType), std::move(fields), cacheCfg);
}
// NOLINTEND(*cplusplus.NewDeleteLeaks)

template class IndexUnordered<number_map<int, Index::KeyEntryPK>>;
template class IndexUnordered<number_map<int64_t, Index::KeyEntryPK>>;
template class IndexUnordered<number_map<double, Index::KeyEntryPK>>;
template class IndexUnordered<number_map<int, Index::KeyEntryPlain>>;
template class IndexUnordered<number_map<int64_t, Index::KeyEntryPlain>>;
template class IndexUnordered<number_map<double, Index::KeyEntryPlain>>;
template class IndexUnordered<number_map<int, Index::KeyEntry>>;
template class IndexUnordered<number_map<int64_t, Index::KeyEntry>>;
template class IndexUnordered<number_map<double, Index::KeyEntry>>;

template class IndexUnordered<str_map<Index::KeyEntryPK>>;
template class IndexUnordered<str_map<Index::KeyEntryPlain>>;
template class IndexUnordered<str_map<Index::KeyEntry>>;

template class IndexUnordered<payload_map<Index::KeyEntryPK>>;
template class IndexUnordered<payload_map<Index::KeyEntryPlain>>;
template class IndexUnordered<payload_map<Index::KeyEntry>>;

template class IndexUnordered<unordered_uuid_map<Index::KeyEntryPK>>;
template class IndexUnordered<unordered_uuid_map<Index::KeyEntryPlain>>;

template class IndexUnordered<GeometryMap<Index::KeyEntryPlain, LinearSplitter, 32, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntry, LinearSplitter, 32, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntryPlain, QuadraticSplitter, 32, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntry, QuadraticSplitter, 32, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntryPlain, GreeneSplitter, 16, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntry, GreeneSplitter, 16, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntryPlain, RStarSplitter, 32, 4>>;
template class IndexUnordered<GeometryMap<Index::KeyEntry, RStarSplitter, 32, 4>>;

static_assert(!PayloadValue::kHasCompressedPtrStorage || sizeof(std::pair<PayloadValue, Index::KeyEntryPK>) == 12);

static_assert(has_fused_find_or_insert<unordered_number_map<int, Index::KeyEntry>>);
static_assert(has_fused_find_or_insert<unordered_str_map<Index::KeyEntry>>);
static_assert(has_fused_find_or_insert<unordered_payload_map<Index::KeyEntry>>);
static_assert(has_fused_find_or_insert<unordered_uuid_map<Index::KeyEntry>>);

}  // namespace reindexer
