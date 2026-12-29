#include "results.h"

#include "core/id_type.h"
#include "core/queryresults/localqueryresults.h"

namespace reindexer::joins {

void NamespaceResults::Insert(IdType rowid, int joinedNsId, uint16_t fieldIdx, LocalQueryResults&& qr) {
	assertrx_throw(fieldIdx < joinedFieldsCount_);
	ItemsOffsets& offsets = offsets_[rowid];
	if (offsets.size() < joinedFieldsCount_) {
		offsets.resize(joinedFieldsCount_);
	}
	for (auto& it : qr) {
		it.GetItemRef().SetNsid(static_cast<uint16_t>(joinedNsId));
	}
	offsets[fieldIdx] = {.offset = uint32_t(items_.Size()), .count = uint32_t(qr.Count())};
	items_.Insert(items_.end(), std::move(qr.Items()).mbegin(), std::move(qr.Items()).mend());
}

void Results::ClearItems() {
	for (auto& ns : *this) {
		ns.Clear();
	}
}

}  // namespace reindexer::joins
