#include "cache.h"
#include "preselect.h"
#include "tools/stringstools.h"

namespace reindexer {

size_t SelectIterator::ApproximateHeapSize() const noexcept {
	size_t size = heap_size() + heap_.heap_size() + approximateStringHeapSize(name);
	for (const auto& result : *this) {
		if (result.OwnsFlatIDSet()) {
			size += IdSetHeapSize(result.flatIds_.storage);
		}
	}
	return size;
}

size_t SelectIteratorContainer::ApproximateHeapSize() const {
	size_t size = StorageHeapSize() + preservedDistincts_.StorageHeapSize();
	const auto accountNode = overloaded{
		Skip<SelectIteratorsBracket, JoinSelectIterator, KnnRawSelectResult, AlwaysTrue, AlwaysFalse, FieldsComparator,
			 ComparatorDistinctMulti, ComparatorDistinctMultiArray, ComparatorDistinctMultiScalarBase<ComparatorDistinctMultiIndexedGetter>,
			 ComparatorDistinctMultiScalarBase<ComparatorDistinctMultiColumnGetter>,
			 ComparatorDistinctMultiScalarBase<ComparatorDistinctMultiScalarGetter>>{},
		[&size](const auto& node) { size += node.ApproximateHeapSize(); }};
	VisitForEach(accountNode);
	preservedDistincts_.VisitForEach(accountNode);
	return size;
}

size_t joins::CacheVal::ApproximateHeapSize() const {
	size_t size = IdSetHeapSize(ids);
	if (preSelect) {
		size += sizeof(*preSelect) + approximateStringHeapSize(preSelect->explainPreSelect) +
				approximateStringHeapSize(preSelect->sortOrder.sortingEntry.expression) + preSelect->compositeStrings.heap_size();
		for (const auto& str : preSelect->compositeStrings) {
			size += str.heap_size();
		}
		size += std::visit(overloaded{[](const SelectIteratorContainer& tree) { return tree.ApproximateHeapSize(); },
									  [](const auto& payload) { return payload.HeapSize(); }},
						   preSelect->payload);
	}
	return size;
}

}  // namespace reindexer
