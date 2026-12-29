#pragma once

#include <optional>
#include <variant>
#include "core/ft/areaholder.h"
#include "core/ft/ft_fast/splitter.h"
#include "core/id_type.h"
#include "core/nsselecter/ranks_holder.h"
#include "tools/rhashmap.h"

namespace reindexer {

class FuncNone;
class Snippet;
class Highlight;
class SnippetN;
class DebugRank;
class RankT;

template <class T, class U>
intrusive_ptr<T> static_ctx_pointer_cast(const intrusive_ptr<U>& r) noexcept {
	assertrx_dbg(dynamic_cast<T*>(r.get()) != nullptr);
	return intrusive_ptr<T>(static_cast<T*>(r.get()));
}

enum class [[nodiscard]] FtCtxType { kFtCtx = 1, kFtArea = 2, kFtAreaDebug = 3, kNotSet = 4 };

using FtFuncVariant = std::variant<FuncNone, Snippet, Highlight, SnippetN, DebugRank>;
struct [[nodiscard]] FtCtxData : public intrusive_atomic_rc_base {
	explicit FtCtxData(FtCtxType t) : ranks(make_intrusive<RanksHolder>()), type(t) {}
	~FtCtxData() override = default;
	typedef intrusive_ptr<FtCtxData> Ptr;
	static Ptr Create(FtCtxType t);
	std::optional<size_t> SizeForCache(int /*maxTotalAreas*/) const noexcept { return sizeof(*this) + ranks->MemorySize(); }
	void CommitAreas() noexcept {}
	RanksHolder::Ptr ranks;
	std::optional<RHashMap<IdType, size_t>> holders;
	const FtCtxType type;
	intrusive_ptr<const ISplitter> splitter;
};

template <typename AreaType>
struct [[nodiscard]] FtCtxAreaData : public FtCtxData {
	explicit FtCtxAreaData(FtCtxType t) : FtCtxData(t) { holders.emplace(); }
	std::optional<size_t> SizeForCache(int maxTotalAreas) const noexcept {
		if (!holders.has_value()) {
			return std::nullopt;
		}
		const auto& rows = *holders;
		if (maxTotalAreas >= 0) {
			size_t remaining = static_cast<size_t>(maxTotalAreas);
			for (const auto& row : rows) {
				const size_t count = area[row.second].GetAreasCount();
				if (count > remaining) {
					return std::nullopt;
				}
				remaining -= count;
			}
		}
		size_t size = sizeof(*this) + ranks->MemorySize() + area.capacity() * sizeof(AreasInDocument<AreaType>);
#ifdef REINDEX_FT_EXTRA_DEBUG
		size += rows.bucket_count() * sizeof(void*) + rows.size() * (sizeof(*rows.begin()) + 2 * sizeof(void*));
#else
		size += rows.allocated_mem_size();
#endif
		for (const auto& doc : area) {
			size += doc.HeapSize();
		}
		return size;
	}
	void CommitAreas() {
		for (auto& doc : area) {
			if (!doc.IsCommitted()) {
				doc.Commit();
			}
		}
	}
	std::vector<AreasInDocument<AreaType>> area;
};

inline FtCtxData::Ptr FtCtxData::Create(FtCtxType t) {
	switch (t) {
		case FtCtxType::kFtCtx:
			return make_intrusive<FtCtxData>(t);
		case FtCtxType::kFtArea:
			return make_intrusive<FtCtxAreaData<Area>>(t);
		case FtCtxType::kFtAreaDebug:
			return make_intrusive<FtCtxAreaData<AreaDebug>>(t);
		case FtCtxType::kNotSet:
		default:
			throw_as_assert;
	}
}

class [[nodiscard]] FtCtx {
public:
	explicit FtCtx(FtCtxData::Ptr data) noexcept : data_(std::move(data)) {}

	void Add(IdType, RankT rank) { data_->ranks->Add(rank); }

	template <typename InputIterator, typename AreaType>
	void Add(InputIterator begin, InputIterator end, RankT rank, AreasInDocument<AreaType>&& areas) {
		intrusive_ptr<FtCtxAreaData<AreaType>> dataArea = static_ctx_pointer_cast<FtCtxAreaData<AreaType>>(data_);
		assertrx_throw(dataArea);
		dataArea->area.emplace_back(std::move(areas));
		auto& data = *data_;
		if (data.holders.has_value()) {
			auto& holders = data.holders.value();
			for (; begin != end; ++begin) {
				data.ranks->Add(rank);
				holders.emplace(*begin, dataArea->area.size() - 1);
			}
		}
	}

	template <typename InputIterator, typename AreaType>
	void Add(InputIterator begin, InputIterator end, RankT rank, const std::vector<bool>& mask, AreasInDocument<AreaType>&& areas) {
		intrusive_ptr<FtCtxAreaData<AreaType>> dataArea = static_ctx_pointer_cast<FtCtxAreaData<AreaType>>(data_);
		assertrx_throw(dataArea);
		auto& data = *data_;
		dataArea->area.emplace_back(std::move(areas));
		if (data.holders.has_value()) {
			auto& holders = data.holders.value();
			for (; begin != end; ++begin) {
				assertrx_dbg(static_cast<size_t>(begin->ToNumber()) < mask.size());
				if (!mask[begin->ToNumber()]) {
					continue;
				}
				data.ranks->Add(rank);
				holders.emplace(*begin, dataArea->area.size() - 1);
			}
		}
	}

	RanksHolder& Ranks() & noexcept { return *data_->ranks; }
	const RanksHolder& Ranks() const& noexcept { return *data_->ranks; }
	auto Ranks() const&& = delete;

	void SetSplitter(intrusive_ptr<const ISplitter> s) noexcept { data_->splitter = std::move(s); }

	const FtCtxData::Ptr& GetData() const& noexcept { return data_; }
	auto GetData() && = delete;

	FtCtxType Type() const noexcept { return data_->type; }

	template <typename Visitor>
	void VisitData(Visitor&& visitor) {
		switch (Type()) {
			case FtCtxType::kFtCtx:
				return visitor(*data_);
			case FtCtxType::kFtArea:
				return visitor(static_cast<FtCtxAreaData<Area>&>(*data_));
			case FtCtxType::kFtAreaDebug:
				return visitor(static_cast<FtCtxAreaData<AreaDebug>&>(*data_));
			case FtCtxType::kNotSet:
			default:
				throw_as_assert;
		}
	}

private:
	FtCtxData::Ptr data_;
};

}  // namespace reindexer
