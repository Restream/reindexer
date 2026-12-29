#include "intermediate_indexes_data.h"

#include "core/index/index.h"
#include "core/payload/payloadfieldvalue.h"
#include "item_tree.h"

namespace reindexer {

void IntermediateIndexesData::SaveOldIndexData(size_t index, ConstPayload& plSave, TreeNode& root) {
	assertrx_throw(index < data_.size());
	if (index == 0) {
		return;
	}
	if (data_[index].isChanged) {
		return;
	}
	auto& data = data_[index];
	if (indexes_.empty()) {
		data.isChanged = true;
		return;
	}
	if (!data.oldDataMaterialized) {
		const auto& idx = *indexes_[index];
		if (!idx.IsFloatVector() && int(index) < plSave.Type().NumFields()) {
			plSave.Get(int(index), data.oldData);
		} else {
			data.oldData = GetIndexData<VariantArray>(root, idx, tm_, plSave);
		}
		if (data.oldData.empty() && !idx.Opts().IsArray() && !idx.Opts().IsSparse()) {
			data.oldData.emplace_back(PayloadFieldValue::GetDefaultValue(idx.KeyType()));
		}
	}
	data.isChanged = true;
}

void IntermediateIndexesData::SetNewIndexData(size_t i, IndexNodeData&& val, Index* index) {
	assertrx_throw(i < data_.size());
	if (i == 0) {
		return;
	}
	data_[i].newData = std::move(val);
	const bool isPoint = index->Type() == IndexRTree && data_[i].newData.Vals.size() == 2;
	for (auto& v : data_[i].newData.Vals) {
		if (isPoint && v.IsNullValue()) {
			v = Variant{0.0};
		}
		std::ignore = v.convert(index->KeyType());
	}
	data_[i].isNewDataNode = true;
	if (data_[i].newData.Vals.empty() && !index->Opts().IsArray() && !index->Opts().IsSparse()) {
		data_[i].newData.Vals.emplace_back(PayloadFieldValue::GetDefaultValue(index->KeyType()));
		data_[i].isNewDataNode = false;
	}
	data_[i].isChanged = true;
}

void IntermediateIndexesData::SaveEmptyOldIndexData(size_t index) {
	assertrx_throw(index < data_.size());
	if (index == 0 || data_[index].isChanged) {
		return;
	}

	auto& data = data_[index];
	if (indexes_.empty()) {
		data.isChanged = true;
		return;
	}
	const auto& idx = *indexes_[index];
	if (!data.oldDataMaterialized && !idx.Opts().IsArray() && !idx.Opts().IsSparse()) {
		data.oldData.emplace_back(PayloadFieldValue::GetDefaultValue(idx.KeyType()));
	}
	data.isChanged = true;
}

std::string_view IntermediateIndexesData::IndexName(size_t index) const {
	if (indexes_.empty()) {
		assertrx_throw(payloadType_ && index < size_t(payloadType_->NumFields()));
		return payloadType_->Field(index).Name();
	}
	assertrx_throw(index < indexes_.size());
	return indexes_[index]->Name();
}

}  // namespace reindexer
