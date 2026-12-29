#pragma once

#include "core/nsselecter/joins/query_joins_table.h"
#include "core/query/query_impl.h"
#include "core/queryresults/itemref.h"
#include "estl/fast_hash_map.h"
#include "tools/assertrx.h"

#include <optional>
#include <vector>

namespace reindexer {

class LocalQueryResults;
class Query;

namespace joins {

/// Offset in 'items_' for left Ns item
struct [[nodiscard]] ItemOffset {
	/// Offset of items in 'items_' container
	uint32_t offset{0};
	/// Amount of joined items for this field
	uint32_t count{0};
};
using ItemsOffsets = h_vector<ItemOffset, 1>;

/// Result of joining entire NamespaceImpl
class [[nodiscard]] NamespaceResults {
public:
	using Offsets = fast_hash_map<IdType, ItemsOffsets>;

	/// Move-insertion of LocalQueryResults (for n-th joined field)
	/// ItemRefs into our results container
	/// @param rowid - rowid of item
	/// @param joinedNsId - nsid of a joined NS.
	/// @param fieldIdx - index of joined field
	/// @param qr - QueryResults reference
	void Insert(IdType rowid, int joinedNsId, uint16_t fieldIdx, LocalQueryResults&& qr);

	/// Gets/sets the number of joined fields
	/// @param joinedFieldsCount - joinItemsProcessors.size()
	void SetJoinedFieldsCount(uint32_t joinedFieldsCount) noexcept { joinedFieldsCount_ = joinedFieldsCount; }
	uint32_t GetFieldsCount() const noexcept { return joinedFieldsCount_; }

	/// @returns total amount of joined items for
	/// all the joined fields
	size_t TotalItems() const noexcept { return items_.Size(); }

	/// Clear stored rows, but keep items buffer for reuse: it may be called many times during a single select.
	/// Joined fields count is a part of the query structure (it is set only once, before the select), so it is kept too.
	void Clear() {
		// hopscotch_hash::clear() scans all buckets even when the map is empty.
		if (offsets_.empty()) {
			assertrx_dbg(items_.Empty());
			return;
		}
		constexpr bool deallocateMemory = false;
		offsets_.clear();
		items_.Clear<deallocateMemory>();
	}

private:
	friend class ItemIterator;
	friend class FieldIterator;
	/// Offsets in 'result' for every item
	Offsets offsets_;
	/// Items for all the joined fields
	ItemRefVector items_;
	/// Amount of joined selectors for this NS
	uint32_t joinedFieldsCount_ = 0;
};

/// Results of joining all the namespaces (in case of merge queries)
class [[nodiscard]] Results : public std::vector<NamespaceResults> {
public:
	using Base = std::vector<NamespaceResults>;
	using Base::Base;
	using JoinsTable = std::optional<QueryJoinsTable>;

	/// Set Query joins table.
	/// @param q - query with join queries.
	const QueryJoinsTable& SetJoinsTable(ConstQueryImpl q) & { return joinsTable_.emplace(q); }

	/// Set Query joins table.
	/// @param joinsTable - query join context.
	void SetJoinsTable(const QueryJoinsTable& joinsTable) { joinsTable_ = joinsTable; }

	/// @return Query Join table.
	const JoinsTable& GetJoinsTable() const noexcept { return joinsTable_; }

	/// Discard all joined rows, keeping the query structure and buffers for the next group.
	void ClearItems();

private:
	JoinsTable joinsTable_;
};

}  // namespace joins
}  // namespace reindexer
