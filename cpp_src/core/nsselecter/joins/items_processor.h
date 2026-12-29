#pragma once

#include <memory>
#include "core/nsselecter/explaincalc.h"
#include "core/nsselecter/joins/cache.h"
#include "core/queryresults/fields_filter.h"
#include "estl/intrusive_ptr.h"
#include "preselect.h"

namespace reindexer {

class FloatVectorsHolderMap;
class FtFunctionsHolder;
class LocalQueryResults;
class NamespaceImpl;
class NamespaceMetadataView;
class QueryPreprocessor;
class RdxContext;
struct QueryResultsContext;

namespace joins {

class ItemsProcessor;
class NamespaceResults;
using ItemsProcessors = std::vector<ItemsProcessor>;

class [[nodiscard]] ItemsProcessor {
	friend QueryPreprocessor;

public:
	using NamespaceImplPtr = intrusive_ptr<NamespaceImpl>;

	struct [[nodiscard]] ResultMetadataView {
		const PayloadType& payloadType;
		const TagsMatcher& tagsMatcher;
		const NamespaceName& nsName;
	};

	template <typename Locker>
	static ItemsProcessors BuildForQuery(int nsid, ConstQueryImpl q, LocalQueryResults&, Locker&, FtFunctionsHolder&,
										 std::vector<QueryResultsContext>&, IsModifyQuery isModifyQuery, const RdxContext&);

	ItemsProcessor(ItemsProcessor&&) noexcept;
	~ItemsProcessor();
	ItemsProcessor& operator=(ItemsProcessor&&) = delete;
	ItemsProcessor(const ItemsProcessor&) = delete;
	ItemsProcessor& operator=(const ItemsProcessor&) = delete;

	bool Process(IdType rowId, ConstPayload pv, FloatVectorsHolderMap*, bool withJoinedItems);
	void BuildSelectIteratorsOfIndexedFields(int* maxIterations, unsigned sortId, const FtFunction::Ptr&, const RdxContext&,
											 SelectIteratorContainer& dst);

	JoinType Type() const noexcept { return joinType_; }
	void SetType(JoinType type) noexcept { joinType_ = type; }
	const std::string& RightNsName() const noexcept { return Impl(itemQuery_).NsName(); }
	int64_t LastUpdateTime() const noexcept { return lastUpdateTime_; }
	ConstJoinedQueryImpl JoinQuery() const noexcept { return joinQuery_; }
	int LeftNsId() const { return leftNsId_; }
	size_t JoinEntryIndex(size_t joinEntry) const noexcept { return joinEntriesStart_ + joinEntry; }
	int Called() const noexcept { return called_; }
	int Matched(bool invert) const noexcept {
		assertrx_dbg(called_ >= matched_);
		return invert ? (called_ - matched_) : matched_;
	}
	const PreSelect& PreSelectResults() const& noexcept { return *preSelect_; }
	// Borrows the metadata of the active preselect representation; its lifetime and namespace locks must be retained.
	ResultMetadataView ResultMetadata() const& noexcept;
	// Borrows index metadata; requires a locked right namespace and a preselect other than Values.
	NamespaceMetadataView RightNsMetadata() const& noexcept;
	const NamespaceResults* LeftNsJoinedResults() const& noexcept;
	Explain::Duration SelectTime() const noexcept { return selectTime_; }
	const std::string& ExplainSelect() const& noexcept { return explainSelect_; }
	std::span<const ItemsProcessor> ChildItemsProcessors() const noexcept { return childItemsProcessors_; }

	auto ExplainSelect() const&& = delete;
	auto PreSelectResults() const&& = delete;
	auto ResultMetadata() const&& = delete;
	auto RightNsMetadata() const&& = delete;
	auto LeftNsJoinedResults() const&& = delete;

private:
	enum class [[nodiscard]] SelectExplainSource : uint8_t { None, WithoutJoinedItems, WithJoinedItems };

	ItemsProcessor(NamespaceImplPtr leftNs, NamespaceImplPtr rightNs, int leftNsId, int rightNsId, CacheRes&& joinRes, Query&& itemQuery,
				   std::shared_ptr<const FieldsFilter> fieldsFilter, LocalQueryResults& result, ConstJoinedQueryImpl joinQuery,
				   size_t joinEntriesStart, PreSelect::CPtr preSelect, uint16_t joinedFieldIdx, ItemsProcessors&& childItemsProcessors,
				   FtFunctionsHolder& selectFunctions, int64_t lastUpdateTime, SetLimit0ForChangeJoin limit0, const RdxContext& rdxCtx);

	bool isOnConditionPreselectEnabled() const noexcept;
	bool selectForOnCondition(Query&, LocalQueryResults&, Explain&, int mainQueryMaxIterations, FloatVectorsHolderMap*, const RdxContext&);
	VariantArray readValuesFromPreSelect(const QueryJoinEntry&) const;
	template <typename Cont, typename Fn>
	VariantArray readValuesOfRightNsFrom(const Cont& from, const Fn& createPayload, const QueryJoinEntry&, const PayloadType&) const;
	bool selectFromRightNs(LocalQueryResults&, ConstQueryImpl, FloatVectorsHolderMap*, SelectExplainSource);
	static bool selectFromPreSelectValues(LocalQueryResults&, ConstQueryImpl, const PreSelect::Values&);

	static joins::PreSelect::CPtr buildPreSelect(ConstQueryImpl query, ConstJoinedQueryImpl joinedQuery, size_t joinedField, int rightNsId,
												 std::span<ItemsProcessor> itemsProcessors, const FieldsFilter& rightNsFilter,
												 const NamespaceImplPtr& ns, const NamespaceImplPtr& jns, LocalQueryResults&,
												 FtFunctionsHolder&, CacheRes&, const RdxContext&);

	template <typename Locker>
	static ItemsProcessor buildItemsProcessor(int nsid, ConstQueryImpl query, size_t joinedField, LocalQueryResults&, Locker& locks,
											  FtFunctionsHolder&, std::vector<QueryResultsContext>&, IsModifyQuery isModifyQuery,
											  const RdxContext&, size_t depth);

	JoinType joinType_;
	int called_, matched_;
	NamespaceImplPtr leftNs_;
	NamespaceImplPtr rightNs_;
	int leftNsId_;
	int rightNsId_;
	CacheRes joinRes_;
	Query itemQuery_;
	std::shared_ptr<const FieldsFilter> fieldsFilter_;
	LocalQueryResults& result_;
	ConstJoinedQueryImpl joinQuery_;
	size_t joinEntriesStart_ = 0;
	PreSelect::CPtr preSelect_;
	std::string explainSelect_;
	SelectExplainSource selectExplainSource_ = SelectExplainSource::None;
	uint16_t joinedFieldIdx_;
	FtFunctionsHolder& selectFunctions_;
	const RdxContext& rdxCtx_;
	bool optimized_ = false;
	int64_t lastUpdateTime_ = 0;
	Explain::Duration selectTime_ = Explain::Duration::zero();
	SetLimit0ForChangeJoin limit0_ = SetLimit0ForChangeJoin_False;
	VariantArray tmpValues_;

	// For nested join queries.
	ItemsProcessors childItemsProcessors_;
	bool skipJoinCache_ = false;
};

inline const NamespaceResults* LeftNsJoinedResults(std::span<const ItemsProcessor> itemsProcessors) noexcept {
	return itemsProcessors.empty() ? nullptr : itemsProcessors.front().LeftNsJoinedResults();
}

}  // namespace joins
}  // namespace reindexer
