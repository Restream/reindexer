#include "item_tree.h"
#include <type_traits>
#include <variant>
#include "core/cjson/tagsmatcher.h"
#include "core/cjson/tagspath.h"
#include "core/enums.h"
#include "core/index/index.h"
#include "core/item_tree/intermediate_indexes_data.h"
#include "core/key_value_type.h"
#include "core/keyvalue/variant.h"
#include "core/payload/payloadfieldvalue.h"
#include "core/payload/payloadiface.h"
#include "core/payload/payloadtype.h"
#include "core/payload/payloadvalue.h"
#include "core/tag_name_index.h"
#include "core/type_consts.h"
#include "estl/h_vector.h"
#include "estl/overloaded.h"
#include "tools/assertrx.h"
#include "tools/errors.h"
namespace reindexer {

void SetTreeNodeValue(TreeNode& node, VariantArray& values, const PayloadType& pt, const TagsMatcher& tm) {
	const int index = node.GetIndex();
	if (values.IsArrayValue()) {
		const auto field = tm.tags2field(node.GetNodePath());
		if ((index > 0 && !pt.Field(index).IsArray()) || (field.IsSparseIndex() && !field.IsArray())) {
			throw Error(errParams, "It's not possible to Update single index fields with arrays!");
		}
		if (node.NeedsTypeChange<ArrayNode>()) {
			node.ChangeToArray();
		}
		node.UpdateArray(values);
	} else {
		if (node.NeedsTypeChange<ValueNode>()) {
			node.ChangeToValue();
		}
		node.UpdateValue(values.empty() ? Variant{} : values.front());
	}
}

namespace {
void validateFloatVectors(const VariantArray& values, const PayloadFieldType& field, bool asArray) {
	for (const Variant& value : values) {
		if (asArray && value.Type().Is<KeyValueType::Tuple>()) {
			validateFloatVectors(value.As<VariantArray>(), field, true);
			continue;
		}
		if (!value.Type().Is<KeyValueType::FloatVector>()) {
			throw Error(errParams, "Inserted field {} type [{}] doesn't match it's index type [{}]", field.Name(), value.Type().Name(),
						field.Type().Name());
		}
		const auto dimension = value.As<ConstFloatVectorView>().Dimension();
		if (!dimension.IsZero() && dimension != field.FloatVectorDimension()) {
			throw Error(errParams, "Float vector field [{}] expects {} dimensions, but got {}", field.Name(),
						field.FloatVectorDimension().Value(), dimension.Value());
		}
	}
}
void writeArray(TreeNode& node, const VariantArray& values, int index) {
	if (node.NeedsTypeChange<ArrayNode>()) {
		node.ChangeToArray();
	}
	node.Clear();
	node.SetIndex(0);
	node.SetHomogeneousArray(false);
	for (const Variant& value : values) {
		if (value.Type().Is<KeyValueType::Tuple>()) {
			auto nested = value.As<VariantArray>();
			writeArray(node.AddArray(TagName::Empty(), nested.size()), nested, index);
		} else {
			std::ignore = node.AddValue(TagName::Empty(), Variant{value}, index);
		}
	}
}
}  // namespace

void SetTreeNodeFloatVectors(TreeNode& node, const VariantArray& values, const PayloadFieldType& field, int index, bool asArray) {
	validateFloatVectors(values, field, asArray);
	if (asArray) {
		writeArray(node, values, index);
	} else {
		if (values.size() > 1) {
			throw Error(errParams, "Attempt to insert multiple ({}) float vectors into single float vector field [{}]", values.size(),
						field.Name());
		}
		if (node.NeedsTypeChange<ValueNode>()) {
			node.ChangeToValue();
		}
		node.SetIndex(index);
		node.UpdateValue(values.empty() ? Variant{ConstFloatVectorView{}} : values.front());
	}
}

void DropTreeNodes(std::span<TreeNode* const> nodes) {
	// Remove array children from the end so their original positions stay valid.
	for (auto it = nodes.rbegin(); it != nodes.rend(); ++it) {
		TreeNode* node = *it;
		if (node->Parent()->IsType<ObjectNode>()) {
			node->Parent()->Drop(TagName(node->ParentIndex()));
		} else {
			node->Parent()->Drop(node->ParentIndex());
		}
	}
}

static bool isIndexArray(const ItemsTreeContext& ctx, int index) {
	assertrx_throw(index > 0);
	if (index < ctx.pt_.NumFields()) {
		return bool(ctx.pt_.Field(index).IsArray());
	}
	assertrx_throw(size_t(index) < ctx.indexes_.size());
	return bool(ctx.indexes_[index]->Opts().IsArray());
}

static bool isIndexFloatVector(const ItemsTreeContext& ctx, int index) {
	assertrx_throw(index > 0);
	if (index < ctx.pt_.NumFields()) {
		return ctx.pt_.Field(index).Type().Is<KeyValueType::FloatVector>();
	}
	assertrx_throw(size_t(index) < ctx.indexes_.size());
	return ctx.indexes_[index]->IsFloatVector();
}

static std::string_view indexName(const ItemsTreeContext& ctx, int index) {
	assertrx_throw(index > 0);
	if (index < ctx.pt_.NumFields()) {
		return ctx.pt_.Field(index).Name();
	}
	assertrx_throw(size_t(index) < ctx.indexes_.size());
	return ctx.indexes_[index]->Name();
}

int ItemsTreeContext::GetSparseIndexIdForTracking(const FieldProperties& field) const {
	if (!field.IsSparseIndex() || indexes_.empty()) {
		return 0;
	}
	assertrx_throw(getIndexByName_);
	return getIndexByName_(tm_.SparseIndex(field.SparseNumber()).name);
}

TreeNode& TreeNode::AddObject(TagName key) {
	return std::visit(overloaded{
						  [&](ObjectNode* object) -> TreeNode& {
							  TreeNode* node = creator_.CreateObject(this, key.AsNumber(), data_.contextIndex_);
							  return object->Push(key, *node);
						  },
						  [&](ArrayNode* array) -> TreeNode& {
							  if (key != TagName::Empty()) {
								  throw Error(errLogic, "Cannot add a named object element to an array");
							  }
							  TreeNode* node = creator_.CreateObject(this, array->Size(), data_.contextIndex_);
							  array->PushBack(*node);
							  return *node;
						  },
						  [](auto) -> TreeNode& { throw Error(errLogic, "Cannot add an object to a non-container node"); },
					  },
					  data_.value_);
}

TreeNode& TreeNode::AddArray(TagName key, uint32_t count) {
	return std::visit(overloaded{
						  [&](ObjectNode* object) -> TreeNode& {
							  TreeNode* node = creator_.CreateArray(count, this, key.AsNumber(), data_.contextIndex_);
							  return object->Push(key, *node);
						  },
						  [&](ArrayNode* array) -> TreeNode& {
							  if (key != TagName::Empty()) {
								  throw Error(errLogic, "Cannot add a named array element to an array");
							  }
							  TreeNode* node = creator_.CreateArray(count, this, array->Size(), data_.contextIndex_);
							  array->PushBack(*node);
							  return *node;
						  },
						  [](auto) -> TreeNode& { throw Error(errLogic, "Cannot add an array to a non-container node"); },
					  },
					  data_.value_);
}

TreeNode& TreeNode::AddValue(TagName key, Variant&& val, unsigned int index, bool isUpdated) {
	return std::visit(overloaded{
						  [&](ObjectNode* object) -> TreeNode& {
							  if (isUpdated && index > 0) {
								  const auto& field = data_.contextIndex_.pt_.Field(index);
								  if (val.IsNullValue() && !field.IsArray()) [[unlikely]] {
									  throw Error(errParams, kNonArrayIndexNullError);
								  }
								  std::ignore = val.convert(field.Type());
							  }
							  TreeNode* node = creator_.CreateValue(std::move(val), index, this, key.AsNumber(), data_.contextIndex_);
							  return object->Push(key, *node);
						  },
						  [&](ArrayNode* array) -> TreeNode& {
							  if (key != TagName::Empty()) {
								  throw Error(errLogic, "Cannot add a named value element to an array");
							  }
							  if (isUpdated && index > 0 && val.IsNullValue()) [[unlikely]] {
								  const Index& idx = *data_.contextIndex_.indexes_[index];
								  if (idx.Type() != IndexRTree && !idx.IsFloatVector()) {
									  const auto& field = data_.contextIndex_.pt_.Field(index);
									  throw Error(errParams, "Field '{}' type mismatch. Passed '{}', expected '{}'", field.Name(),
												  val.Type().Name(), field.Type().Name());
								  }
							  }
							  TreeNode* node = creator_.CreateValue(std::move(val), index, this, array->Size(), data_.contextIndex_);
							  array->PushBack(*node);
							  return *node;
						  },
						  [](auto) -> TreeNode& { throw Error(errLogic, "Cannot add a value to a non-container node"); },
					  },
					  data_.value_);
}

TagsPath TreeNode::GetNodePath() const {
	TagsPath path;
	const TreeNode* cur = this;
	do {
		if (cur->nodeParent_ != nullptr && cur->nodeParent_->IsType<ObjectNode>()) {
			path.emplace_back(cur->parentId_);
		}
		cur = cur->nodeParent_;
	} while (cur != nullptr);
	std::reverse(path.begin(), path.end());
	return path;
}

TagsPathWithSubscripts TreeNode::GetNodeIndexedPath() const {
	TagsPathWithSubscripts path;
	const TreeNode* cur = this;
	while (cur->nodeParent_) {
		if (cur->nodeParent_->IsType<ObjectNode>()) {
			path.emplace_back(TagName{cur->parentId_});
		} else if (cur->nodeParent_->IsType<ArrayNode>()) {
			path.emplace_back(TagIndex{cur->parentId_});
		}
		cur = cur->nodeParent_;
	}
	std::reverse(path.begin(), path.end());
	return path;
}

void TreeNode::UpdateValue(Variant val) {
	auto* valueNode = GetIf<ValueNode>();
	if (!valueNode) {
		throw Error(errLogic, "Update value not supported node");
	}
	if (data_.index_ > 0) {
		const auto& field = data_.contextIndex_.pt_.Field(data_.index_);
		if (val.IsNullValue()) [[unlikely]] {
			if (!field.IsArray()) {
				throw Error(errParams, kNonArrayIndexNullError);
			}
			if (nodeParent_ && nodeParent_->IsType<ArrayNode>()) {
				// R-tree coordinates use the same null-to-zero conversion as a complete point update.
				const bool isPoint = field.Type().Is<KeyValueType::Double>() && field.ArrayDims() == 2;
				if (!isPoint) {
					throw Error(errParams, "Field '{}' type mismatch. Passed '{}', expected '{}'", field.Name(), val.Type().Name(),
								field.Type().Name());
				}
				val = Variant{0.0};
			}
		}
		std::ignore = val.convert(field.Type());
	} else if (val.Type().Is<KeyValueType::Uuid>()) {
		// Keep UUIDs outside the payload in the string form used by CJSON decoding.
		// This keeps the tuple representation and its checksum stable across serialization.
		std::ignore = val.convert(KeyValueType::String{});
	}
	KeyValueType arrValType{KeyValueType::Undefined{}};
	auto* parentArray = nodeParent_ ? nodeParent_->GetIf<ArrayNode>() : nullptr;
	if (parentArray) {
		if (parentArray->Homogeneous() && parentArray->Size() >= 1) {
			if (auto* firstValue = parentArray->Values()[0]->GetIf<ValueNode>()) {
				arrValType = firstValue->Value().Type();
			}
		}
	}
	auto valType = val.Type();
	valueNode->SetValue(std::move(val));
	if (parentArray && !arrValType.IsSame(valType)) {
		MarkParentArraysForNormalization();
	}
}

void TreeNode::UpdateArray(VariantArray& newValues) {
	auto* arr = GetIf<ArrayNode>();
	if (!arr) {
		throw Error(errLogic, "Cannot update array elements on a non-array node");
	}

	TagsPath path = GetNodePath();
	FieldProperties fp = data_.contextIndex_.tm_.tags2field(path);

	if (arr->Size() == 0) {
		if (data_.index_ > 0) {
			data_.contextIndex_.indexData_.SaveEmptyOldIndexData(data_.index_);
		} else if (fp.IsSparseIndex()) {
			const int indexId = data_.contextIndex_.GetSparseIndexIdForTracking(fp);
			if (indexId > 0) {
				data_.contextIndex_.indexData_.SaveEmptyOldIndexData(indexId);
			}
		}
	}
	Clear();

	if (newValues.empty()) {
		if (fp.IsSparseIndex()) {
			MarkArrayForNormalization();
			return;
		}
	}
	for (auto v : newValues) {
		if (v.Type().Is<KeyValueType::Tuple>()) {
			VariantArray nestedValues = v.As<VariantArray>();
			// Deserialized strings borrow the tuple buffer, but tree nodes outlive temporary nested tuples.
			nestedValues.EnsureHold();
			TreeNode& nestedNode = AddArray(TagName::Empty(), nestedValues.size());
			nestedNode.UpdateArray(nestedValues);
			continue;
		}

		int regularArrayIndex = data_.index_;
		if (regularArrayIndex == 0 && fp.IsRegularIndex()) {
			const int index = fp.IndexNumber();
			if (!isIndexFloatVector(data_.contextIndex_, index) && isIndexArray(data_.contextIndex_, index)) {
				regularArrayIndex = index;
			}
		}
		if (regularArrayIndex > 0) {
			const auto& fieldType = data_.contextIndex_.pt_.Field(regularArrayIndex);
			// R-tree points are fixed-size double arrays in the payload metadata.
			const bool isPoint = fieldType.IsArray() && fieldType.Type().Is<KeyValueType::Double>() && fieldType.ArrayDims() == 2;
			if (v.IsNullValue()) {
				if (!isPoint) {
					throw Error(errParams, "Field '{}' type mismatch. Passed '{}', expected '{}'", fieldType.Name(), v.Type().Name(),
								fieldType.Type().Name());
				}
				if (newValues.IsNullValue()) {
					// A single null denotes an empty point, rather than a coordinate.
					break;
				}
				// Match the R-tree's coordinate conversion before the payload is materialized.
				v = Variant{0.0};
			}
			std::ignore = v.convert(fieldType.Type());
			TreeNode* tn = creator_.CreateValue(std::move(v), 0, this, arr->Size(), data_.contextIndex_);
			arr->PushBack(*tn);

		} else {
			if (fp.IsSparseIndex()) {
				const auto& sparseIndexData = data_.contextIndex_.tm_.SparseIndex(fp.SparseNumber());
				std::ignore = v.convert(sparseIndexData.dataType);
				TreeNode* tn = creator_.CreateValue(std::move(v), 0, this, arr->Size(), data_.contextIndex_);
				arr->PushBack(*tn);

			} else {
				if (v.Type().Is<KeyValueType::Uuid>()) {
					// A non-indexed UUID is stored in cjson and rewritten as a string on load.
					std::ignore = v.convert(KeyValueType::String{});
				}
				TreeNode* tn = creator_.CreateValue(std::move(v), 0, this, arr->Size(), data_.contextIndex_);
				arr->PushBack(*tn);
			}
		}
	}
	MarkArrayForNormalization();
}

void TreeNode::MarkArrayForNormalization() {
	GetIf<ArrayNode>()->MarkForNormalization();
	subtreeNeedsNormalization_ = true;
	MarkParentArraysForNormalization();
}

void TreeNode::MarkParentArraysForNormalization() {
	bool needsNormalization = subtreeNeedsNormalization_;
	for (TreeNode* node = nodeParent_; node != nullptr; node = node->nodeParent_) {
		if (auto* array = node->GetIf<ArrayNode>()) {
			array->MarkForNormalization();
			needsNormalization = true;
		}
		if (needsNormalization) {
			node->subtreeNeedsNormalization_ = true;
		}
	}
}

void TreeNode::MarkArraysForNormalization() {
	MarkSubtreeArraysForNormalization();
	MarkParentArraysForNormalization();
}

void TreeNode::MarkSubtreeArraysForNormalization() {
	if (auto* object = GetIf<ObjectNode>()) {
		subtreeNeedsNormalization_ = false;
		for (const auto& [child, tag] : *object) {
			(void)tag;
			if (child) {
				child->MarkSubtreeArraysForNormalization();
				subtreeNeedsNormalization_ |= child->subtreeNeedsNormalization_;
			}
		}
	} else if (auto* array = GetIf<ArrayNode>()) {
		array->MarkForNormalization();
		subtreeNeedsNormalization_ = true;
		for (TreeNode* child : array->Values()) {
			child->MarkSubtreeArraysForNormalization();
		}
	}
}

void TreeNode::BindToIndex(int index) {
	if (IsType<ValueNode>()) {
		SetIndex(index);
		return;
	}
	if (auto* array = GetIf<ArrayNode>()) {
		bool isFlat = array->Homogeneous();
		for (const TreeNode* child : array->Values()) {
			if (!child->IsType<ValueNode>()) {
				isFlat = false;
				break;
			}
		}
		if (isFlat) {
			SetIndex(index);
			for (TreeNode* child : array->Values()) {
				child->SetIndex(index);
			}
		} else {
			SetIndex(0);
			array->SetHomogeneous(false);
			for (TreeNode* child : array->Values()) {
				child->BindToIndex(index);
			}
		}
		return;
	}
	throw Error(errParams, "Unable to bind object node to regular index '{}'", indexName(data_.contextIndex_, index));
}

void TreeNode::NormalizeCurrentArray(ArrayNode& array) {
	bool allValues = true;
	bool sameType = true;
	KeyValueType type{KeyValueType::Undefined{}};
	for (const TreeNode* child : array.Values()) {
		if (!child->IsType<ValueNode>()) {
			allValues = false;
			break;
		}
		if (type.Is<KeyValueType::Undefined>()) {
			type = child->Value().Type();
		} else if (!child->Value().Type().IsSame(type)) {
			sameType = false;
		}
	}

	const FieldProperties field = data_.contextIndex_.tm_.tags2field(GetNodePath());
	if (field.IsRegularIndex()) {
		const int index = field.IndexNumber();
		if (isIndexFloatVector(data_.contextIndex_, index)) {
			return;
		}
		if (isIndexArray(data_.contextIndex_, index)) {
			if (allValues && sameType) {
				SetIndex(index);
				array.SetHomogeneous(true);
				for (TreeNode* child : array.Values()) {
					child->SetIndex(index);
				}
			} else {
				for (TreeNode* child : array.Values()) {
					child->BindToIndex(index);
				}
				SetIndex(0);
				array.SetHomogeneous(false);
			}
			return;
		}
	}

	bool hasIndexRefs = false;
	for (const TreeNode* child : array.Values()) {
		if (child->GetIndex() > 0) {
			hasIndexRefs = true;
			break;
		}
	}
	if (allValues && sameType && !hasIndexRefs) {
		SetIndex(0);
		array.SetHomogeneous(true);
	} else {
		array.SetHomogeneous(false);
	}
}

void TreeNode::NormalizeMarkedArrays() {
	if (!subtreeNeedsNormalization_) {
		return;
	}
	if (auto* object = GetIf<ObjectNode>()) {
		for (const auto& [child, tag] : *object) {
			(void)tag;
			if (child && child->subtreeNeedsNormalization_) {
				child->NormalizeMarkedArrays();
			}
		}
	} else if (auto* array = GetIf<ArrayNode>()) {
		for (TreeNode* child : array->Values()) {
			if (child->subtreeNeedsNormalization_) {
				child->NormalizeMarkedArrays();
			}
		}
		if (array->NeedsNormalization()) {
			NormalizeCurrentArray(*array);
			array->ResetNormalizationFlag();
		}
	}
	subtreeNeedsNormalization_ = false;
}

void TreeNode::Drop(int id) {
	if (auto* arr = GetIf<ArrayNode>()) {
		arr->Erase(id);
		MarkArrayForNormalization();
		auto& values = arr->Values();
		for (size_t i = id; i < values.size(); i++) {
			values[i]->parentId_--;
		}
	} else {
		assertrx_throw(false);
	}
}

void TreeNode::Drop(TagName id) {
	if (auto* obj = GetIf<ObjectNode>()) {
		obj->Erase(id);
	} else {
		assertrx_throw(false);
	}
}

void TreeNode::Dump(std::string& outPut, const TagsMatcher& tm) const {
	std::visit(
		overloaded{[&](ObjectNode* object) {
					   outPut += '{';
					   bool first = true;
					   for (const auto& [node, tag] : *object) {
						   if (!node) {
							   continue;
						   }
						   if (!first) {
							   outPut += ',';
						   }
						   first = false;
						   outPut += '"';
						   if (data_.index_ > 0) {
							   outPut += '@';
						   }
						   outPut += tm.tag2name(tag);
						   outPut += "\":";
						   node->Dump(outPut, tm);
					   }
					   outPut += '}';
				   },
				   [&](ArrayNode* array) {
					   if (data_.index_ > 0) {
						   outPut += '@';
					   }
					   outPut += '[';
					   bool first = true;
					   for (const TreeNode* node : array->Values()) {
						   if (!first) {
							   outPut += ',';
						   }
						   first = false;
						   node->Dump(outPut, tm);
					   }
					   outPut += ']';
				   },
				   [&](ValueNode* valueNode) {
					   const Variant& value = valueNode->Value();
					   if (data_.index_ > 0) {
						   outPut += '@';
					   }
					   value.Type().EvaluateOneOf(
						   [&](KeyValueType::Bool) { outPut += value.As<bool>() ? "true" : "false"; },
						   [&](concepts::OneOf<KeyValueType::Int, KeyValueType::Int64, KeyValueType::Double, KeyValueType::Float> auto) {
							   outPut += value.As<std::string>();
						   },
						   [&](concepts::OneOf<KeyValueType::String, KeyValueType::Uuid> auto) {
							   outPut += '"';
							   outPut += value.As<std::string>();
							   outPut += '"';
						   },
						   [&](KeyValueType::Null) { outPut += "null"; },
						   [](concepts::OneOf<KeyValueType::Undefined, KeyValueType::Tuple, KeyValueType::Composite> auto) {},
						   [&](KeyValueType::FloatVector) {
							   const ConstFloatVectorView fv{value};
							   outPut += '"';
							   outPut += "FloatVector ";
							   outPut += std::to_string(fv.Dimension().Value());
							   if (!fv.IsStripped()) {
								   outPut += " Data ";
								   if (!fv.IsEmpty()) {
									   const auto* data = fv.Data();
									   for (int i = 0; i < fv.Dimension().Value(); ++i) {
										   outPut += std::to_string(data[i]);
										   outPut += ' ';
									   }
								   }
							   }
							   outPut += '"';
						   });
				   }},
		data_.value_);
}

void TreeNode::SaveOldIndexDataForSubtree(IntermediateIndexesData& indexData, ConstPayload& plSave, TreeNode& root) const {
	if (auto* obj = GetIf<ObjectNode>()) {
		for (const auto& p : *obj) {
			if (p.first) {
				p.first->SaveOldIndexDataForSubtree(indexData, plSave, root);
			}
		}
	} else if (auto* arr = GetIf<ArrayNode>()) {
		saveOldIndexData(indexData, plSave, root);
		for (const auto& p : arr->Values()) {
			p->SaveOldIndexDataForSubtree(indexData, plSave, root);
		}
	} else if (IsType<ValueNode>()) {
		saveOldIndexData(indexData, plSave, root);
	} else {
		assertrx_throw(false);
	}
}

bool TreeNode::IsArrayIndex() const {
	int index = GetIndex();
	if (index > 0) {
		return isIndexArray(data_.contextIndex_, index);
	}
	const auto field = data_.contextIndex_.tm_.tags2field(GetNodePath());
	return field.IsSparseIndex() && data_.contextIndex_.tm_.SparseIndex(field.SparseNumber()).isArray;
}

void TreeNode::ChangeToArray() { changeType(creator_.GetArrayNode()); }
void TreeNode::ChangeToObject() { changeType(creator_.GetObjectNode()); }
void TreeNode::ChangeToValue() { changeType(creator_.GetValueNode()); }

bool TreeNode::ContainsMultidimensionalArray(TagsPathView tp) const {
	if (tp.empty()) {
		return false;
	}
	TagsPathCursor cursor{*this, tp};
	for (const TreeNode* n = cursor.Next(); n != nullptr; n = cursor.Next()) {
		TagsPathWithSubscripts path = n->GetNodeIndexedPath();
		bool prevArray = false;
		for (auto v : path) {
			if (v.IsTagIndex()) {
				if (!prevArray) {
					prevArray = true;
				} else {
					return true;
				}
			} else if (v.IsTagName()) {
				prevArray = false;
			}
		}
	}
	return false;
}

void TreeNode::GetCJSON(WrSerializer& wrser, Payload& pl, TagName tagName, const PayloadValue& pvSave,
						const IntermediateIndexesData& indexData, std::vector<IndexedArrayData>& arrayBuf) const {
	for (auto& k : arrayBuf) {
		k.Reset();
	}

	std::bitset<kMaxIndexes> indexSaved;
	indexSaved.set(0);
	getCJSONInternal(wrser, pl, tagName, arrayBuf, indexSaved, nullptr);
	for (unsigned i = 0; i < arrayBuf.size(); ++i) {
		if (arrayBuf[i].isPresent) {
			pl.Set(i, arrayBuf[i].values);
			indexSaved.set(i);
		}
	}

	if (pl.Type().NumFields() != int(indexSaved.count())) {
		ConstPayload plSave(pl.Type(), pvSave);
		for (int i = 1; i < pl.Type().NumFields(); i++) {
			if (!indexSaved.test(i)) {
				if (indexData.IsIndexChanged(i)) {
					pl.Set(i, indexData.IndexDataValueNew(i));
				} else {
					VariantArray v;
					plSave.Get(i, v);
					pl.Set(i, v);
				}
			}
		}
	}
}

void TreeNode::GetCJSON(WrSerializer& wrser, Payload& pl, TagName tagName, std::vector<IndexedArrayData>& arrayBuf,
						ScalarIndexesSetT& objectScalarIndexes) const {
	for (auto& k : arrayBuf) {
		k.Reset();
	}
	objectScalarIndexes.reset();
	std::bitset<kMaxIndexes> indexSaved;
	indexSaved.set(0);
	getCJSONInternal(wrser, pl, tagName, arrayBuf, indexSaved, &objectScalarIndexes);
	for (unsigned i = 0; i < arrayBuf.size(); ++i) {
		if (arrayBuf[i].isPresent) {
			pl.Set(i, arrayBuf[i].values);
		}
	}
}

void TreeNode::PutVariant(const Variant& kv, WrSerializer& wrSer) const {
	kv.Type().EvaluateOneOf(
		[&](KeyValueType::Tuple) { assertrx(false); }, [&](KeyValueType::Bool) { wrSer.PutBool(bool(kv)); },
		[&](KeyValueType::Int64) { wrSer.PutVarint(int64_t(kv)); }, [&](KeyValueType::Int) { wrSer.PutVarint(int(kv)); },
		[&](KeyValueType::Double) { wrSer.PutDouble(double(kv)); }, [&](KeyValueType::Float) { wrSer.PutFloat(float(kv)); },
		[&](KeyValueType::String) { wrSer.PutVString(std::string_view(kv)); }, [&](KeyValueType::Null) noexcept {},
		[&](KeyValueType::Uuid) { wrSer.PutUuid(Uuid{kv}); }, [&](KeyValueType::FloatVector) { assertrx(false); },
		[&](concepts::OneOf<KeyValueType::Composite, KeyValueType::Undefined> auto) {
			throw Error(errLogic, "Unknown key type '{}'", kv.Type().Name());
		});
}

void TreeNode::getCJSONInternal(WrSerializer& wrser, Payload& pl, TagName tagName, std::vector<IndexedArrayData>& arrayBuf,
								std::bitset<kMaxIndexes>& indexLoaded, ScalarIndexesSetT* objectScalarIndexes) const {
	const auto markArrayPresent = [&]() -> VariantArray& {
		const auto index = size_t(data_.index_);
		if (index >= arrayBuf.size()) {
			arrayBuf.resize(pl.Type().NumFields());
		}
		auto& slot = arrayBuf[index];
		slot.isPresent = true;
		return slot.values;
	};
	const auto markScalarIndexWritten = [&]() {
		if (indexLoaded.test(data_.index_)) {
			throw Error(errParams, "Non-array field '{}' [{}] from '{}' can only be encoded once.", pl.Type().Field(data_.index_).Name(),
						data_.index_, pl.Type().Name());
		}
		indexLoaded.set(data_.index_);
	};

	std::visit(overloaded{[&](ObjectNode* o) {
							  ctag object{TAG_OBJECT, tagName};
							  wrser.PutCTag(object);
							  for (auto& v : *o) {
								  if (!v.first) {
									  continue;
								  }
								  v.first->getCJSONInternal(wrser, pl, v.second, arrayBuf, indexLoaded, objectScalarIndexes);
							  }
							  ctag tagEnd{TAG_END, TagName::Empty()};
							  wrser.PutCTag(tagEnd);
						  },
						  [&](ArrayNode* a) {
							  if (data_.index_ > 0) {
								  if (!pl.Type().Field(data_.index_).IsArray()) {
									  markScalarIndexWritten();
									  if (objectScalarIndexes) {
										  objectScalarIndexes->set(data_.index_);
									  }
								  }
								  wrser.PutCTag({TAG_ARRAY, tagName, data_.index_});
								  wrser.PutVarUint(a->Size());
								  assertrx(a->Homogeneous());
								  auto& values = markArrayPresent();
								  for (auto& tn : a->Values()) {
									  values.emplace_back(tn->Value());
								  }

							  } else {
								  wrser.PutCTag({TAG_ARRAY, tagName});
								  const auto size = a->Size();
								  if (size == 0) {
									  wrser.PutCArrayTag(carraytag{0, TAG_OBJECT});
								  } else if (a->Homogeneous()) {
									  const auto type = a->Values()[0]->Value().Type().ToTagType();
									  wrser.PutCArrayTag(carraytag{uint32_t(size), type});
									  for (const TreeNode* node : a->Values()) {
										  PutVariant(node->Value(), wrser);
									  }
								  } else {
									  wrser.PutCArrayTag(carraytag{uint32_t(size), TAG_OBJECT});
									  for (const TreeNode* node : a->Values()) {
										  node->getCJSONInternal(wrser, pl, TagName::Empty(), arrayBuf, indexLoaded, objectScalarIndexes);
									  }
								  }
							  }
						  },
						  [&](ValueNode* val) {
							  const Variant& v = val->Value();
							  if (v.IsNullValue()) {
								  if (data_.index_ > 0 && IsArrayIndex()) {
									  std::ignore = markArrayPresent();
									  if (objectScalarIndexes && !tagName.IsEmpty() && !pl.Type().Field(data_.index_).IsFloatVector()) {
										  objectScalarIndexes->set(data_.index_);
									  }
								  }
								  // Raw nulls have no payload reference; scalar fields keep their default value.
								  wrser.PutCTag(ctag{TAG_NULL, tagName});
								  return;
							  }
							  if (data_.index_ > 0) {
								  const auto& field = pl.Type().Field(data_.index_);
								  if (objectScalarIndexes && (!field.IsArray() || (!field.IsFloatVector() && !tagName.IsEmpty()))) {
									  objectScalarIndexes->set(data_.index_);
								  }
								  if (field.IsArray()) {  // scalar in cjson, but index isarray==true
									  auto& values = markArrayPresent();
									  values.emplace_back(v);
								  } else {
									  markScalarIndexWritten();
									  pl.Set(data_.index_, v);
								  }
								  if (v.Type().Is<KeyValueType::FloatVector>()) {
									  wrser.PutCTag(ctag{TAG_ARRAY, tagName, int(data_.index_)});
									  ConstFloatVectorView cfvv = ConstFloatVectorView(v);
									  wrser.PutVarUint(cfvv.Dimension().Value());
								  } else {
									  TagType tt = v.Type().ToTagType();
									  wrser.PutCTag(ctag{tt, tagName, int(data_.index_)});
								  }
							  } else {
								  wrser.PutCTag(ctag{v.Type().ToTagType(), tagName});
								  PutVariant(v, wrser);
							  }
						  }},
			   data_.value_);
}

TreeNode& ObjectNode::GetOrCreate(TagName n, TreeNode& parent, ItemsTreeContext& ic) {
	if (TreeNode* node = Get(n)) {
		return *node;
	}
	TreeNode& node = parent.AddObject(n);
	TagsPath tp = node.GetNodePath();
	int index = ic.tm_.tags2field(tp).IndexNumber();
	if (index > 0) {
		node.SetIndex(index);
	}
	return node;
}

template <concepts::OneOf<VariantArray, IntermediateIndexesData::IndexNodeData, h_vector<TreeNode*, 4>> V>
void GetNextIndexData(std::span<const TagName> p, TreeNode& cur, V& data, IsSparse isSparse, KeyValueType type, NullAllowed allowNull,
					  const ConstPayload& plSave) {
	std::visit(overloaded{[&](ObjectNode* object) {
							  if (p.empty()) {
								  // An object at the end of the path contributes no scalar index values.
								  // {"items": [10, {}, 20]}
								  return;
							  }
							  if (TreeNode* node = object->Get(p.front()); node) {
								  GetNextIndexData(p.subspan(1), *node, data, isSparse, type, allowNull, plSave);
							  }
						  },
						  [&](ArrayNode* array) {
							  if constexpr (std::is_same_v<IntermediateIndexesData::IndexNodeData, V>) {
								  if (p.empty() && allowNull) {
									  std::ignore = data.Vals.MarkArray();
								  }
							  }
							  for (TreeNode* node : array->Values()) {
								  GetNextIndexData(p, *node, data, isSparse, type, allowNull, plSave);
							  }
						  },
						  [&](ValueNode* value) {
							  if (!p.empty()) {
								  // A scalar cannot contain the remaining path, so it contributes no index values.
								  // path=items.price item={"items": [{"price": 10}, 42, {"price": 20}]}
								  return;
							  }
							  if (value->IsValueSet()) {
								  if (value->Value().IsNullValue() && !allowNull && (cur.GetIndex() > 0 || cur.IsArrayIndex())) {
									  return;
								  }
								  Variant v = value->Value();
								  if (isSparse) {
									  std::ignore = v.convert(type);
								  }
								  if constexpr (std::is_same_v<VariantArray, V>) {
									  data.emplace_back(std::move(v));
								  } else if constexpr (std::is_same_v<IntermediateIndexesData::IndexNodeData, V>) {
									  data.Vals.emplace_back(std::move(v));
									  data.Nodes.emplace_back(&cur);
								  } else {
									  data.emplace_back(&cur);
								  }
								  return;
							  }

							  const int indexNum = cur.GetIndex();
							  // The node has just been created and assigned an index number, but its value has not been set yet.
							  // We need to collect the old values to remove them from the index.
							  if (indexNum > 0) {
								  VariantArray vals;
								  plSave.Get(indexNum, vals);
								  assertrx_throw(vals.size() == 1);
								  if constexpr (std::is_same_v<VariantArray, V>) {
									  data.emplace_back(vals[0]);
								  } else if constexpr (std::is_same_v<IntermediateIndexesData::IndexNodeData, V>) {
									  data.Vals.emplace_back(vals[0]);
									  data.Nodes.emplace_back(&cur);
								  } else {
									  data.emplace_back(&cur);
								  }
							  }
						  }},
			   cur.data_.value_);
}

template <concepts::OneOf<VariantArray, IntermediateIndexesData::IndexNodeData, h_vector<TreeNode*, 4>> V>
V GetIndexData(TreeNode& root, const Index& index, const TagsMatcher& tm, const ConstPayload& plSave) {
	const IsSparse isSparse = index.Opts().IsSparse();
	const NullAllowed allowNull{index.Type() == IndexRTree};
	V data;
	for (const auto field : index.Fields()) {
		if (const auto* path = field.TryPath()) {
			const auto& tagsPath = *path;
			std::span<const TagName> pp{tagsPath};
			GetNextIndexData(pp, root, data, isSparse, index.KeyType(), allowNull, plSave);
		} else {
			const auto& paths = index.GetPayloadType().Field(field.GetIndex()).JsonPaths();
			for (const auto& jsonPath : paths) {
				TagsPath path = tm.path2tag(jsonPath);
				std::span<const TagName> pp{path};
				GetNextIndexData(pp, root, data, IsSparse_False, KeyValueType::Null{}, allowNull, plSave);
			}
		}
	}
	if constexpr (std::is_same_v<VariantArray, V>) {
		if (data.empty() && !isSparse && !index.Opts().IsArray() && !IsComposite(index.Type())) {
			data.emplace_back(PayloadFieldValue::GetDefaultValue(index.KeyType()));
		}
	}
	return data;
}

VariantArray GetIndexFieldData(TreeNode& root, int field, const PayloadType& pt, const TagsMatcher& tm, const ConstPayload& oldPayload) {
	const auto& fieldType = pt.Field(field);
	VariantArray data;
	for (const auto& jsonPath : fieldType.JsonPaths()) {
		TagsPath path = tm.path2tag(jsonPath);
		GetNextIndexData(std::span<const TagName>{path}, root, data, IsSparse_False, KeyValueType::Null{}, NullAllowed_False, oldPayload);
	}
	if (fieldType.IsArray()) {
		std::ignore = data.MarkArray();
	} else if (data.empty()) {
		data.emplace_back(PayloadFieldValue::GetDefaultValue(fieldType.Type()));
	}
	return data;
}

template VariantArray GetIndexData<VariantArray>(TreeNode&, const Index&, const TagsMatcher&, const ConstPayload&);

template IntermediateIndexesData::IndexNodeData GetIndexData<IntermediateIndexesData::IndexNodeData>(TreeNode&, const Index&,
																									 const TagsMatcher&,
																									 const ConstPayload&);

template h_vector<TreeNode*, 4> GetIndexData<h_vector<TreeNode*, 4>>(TreeNode&, const Index&, const TagsMatcher&, const ConstPayload&);

void NextByPath(std::span<const IndexedPathNode> path, const TreeNode& node, VariantArray& data) {
	std::visit(overloaded{[&](ObjectNode* object) {
							  if (path.empty()) {
								  throw Error(errLogic, "Cannot extract scalar values from an object node");
							  }
							  if (!path.front().IsTagName()) {
								  throw Error(errLogic, "Expected a field name when traversing an object node, got an array index");
							  }
							  if (const TreeNode* child = object->Get(path.front().GetTagName())) {
								  NextByPath(path.subspan(1), *child, data);
							  }
						  },
						  [&](ArrayNode* array) {
							  const auto& children = array->Values();
							  if (path.empty()) {
								  for (const TreeNode* child : children) {
									  NextByPath(path, *child, data);
								  }
								  return;
							  }

							  const auto& tag = path.front();
							  if (!tag.IsTagIndex()) {
								  throw Error(errLogic, "Expected an array index when traversing an array node, got a field name");
							  }

							  const auto remaining = path.subspan(1);
							  if (tag.IsTagIndexNotAll()) {
								  const size_t index = tag.GetTagIndex().AsNumber();
								  if (index >= children.size()) {
									  throw Error(errLogic, "Array index {} is out of range for an array of size {}", index,
												  children.size());
								  }
								  NextByPath(remaining, *children[index], data);
							  } else {
								  for (const TreeNode* child : children) {
									  NextByPath(remaining, *child, data);
								  }
							  }
						  },
						  [&](ValueNode* value) {
							  if (!path.empty()) {
								  return;
							  }
							  if (const TreeNode* parent = node.Parent(); parent && parent->IsType<ArrayNode>()) {
								  std::ignore = data.MarkArray(true);
							  }
							  data.emplace_back(value->Value());
						  }},
			   node.data_.value_);
}

VariantArray GetDataByPath(TagsPathWithSubscriptsView path, const TreeNode& root) {
	VariantArray data;
	if (!path.empty()) {
		NextByPath(path, root, data);
	}
	return data;
}

UpdatePathCursor::Result UpdatePathCursor::findFirst(TreeNode& cur, std::span<const IndexedPathNode> path) {
	if (path.empty()) {
		throw Error(errLogic, "Cannot find a node to update: path is empty");
	}
	const auto& pathElement = path.front();
	if (pathElement.IsTagName()) {
		if (cur.IsType<ArrayNode>()) {
			throw Error(errParams, "Incorrect path, node is array, not object");
		}
		// A missing parent is provisionally created as an ObjectNode. Its index type still applies.
		const auto parentPath = path_.first(path_.size() - path.size());
		const auto field = ci_.tm_.tags2field(parentPath);
		if (field.IsRegularIndex()) [[unlikely]] {
			throw Error(errParams, "Can't change type 'value' to 'object' for index node");
		}
		if (field.IsSparseIndex()) [[unlikely]] {
			throw Error(errParams, "Can't change type 'value' to 'object' for sparse index node");
		}
		if (cur.IsType<ValueNode>()) {
			cur.ChangeToObject();
		}

		auto* obj = std::get<ObjectNode*>(cur.data_.value_);
		TreeNode& node = obj->GetOrCreate(pathElement.GetTagName(), cur, ci_);
		if (path.size() == 1) {
			return {&node, Status::Found};
		} else {
			return findFirst(node, path.subspan(1));
		}

	} else if (pathElement.IsTagIndex()) {
		auto* arr = cur.GetIf<ArrayNode>();
		if (!arr) {
			throw Error(errParams, "Can't update non-array fields using array index");
		}
		if (pathElement.IsTagIndexNotAll()) {
			uint32_t index = pathElement.GetTagIndex().AsNumber();
			if (index >= arr->Size()) {
				return {nullptr, Status::PathNotFound};
			}
			TreeNode* n = arr->Values()[index];
			if (path.size() == 1) {
				return {n, Status::Found};
			} else {
				return findFirst(*n, path.subspan(1));
			}
		} else {
			iterable_ = true;
			Status status = Status::End;
			for (TreeNode* node : arr->Values()) {
				if (path.size() == 1) {
					return {node, Status::Found};
				}
				auto result = findFirst(*node, path.subspan(1));
				if (result.status == Status::Found) {
					return result;
				}
				if (result.status == Status::PathNotFound) {
					status = Status::PathNotFound;
				}
			}
			return {nullptr, status};
		}
	} else {
		assertrx_throw(false);
	}
	return {nullptr, Status::PathNotFound};
}

template <typename Node, typename First>
Node* getNextNodeByIndexedPath(Node* cur, std::span<const IndexedPathNode> path, bool iterable, First&& first) {
	if (!iterable) {
		return nullptr;
	}
	size_t pathCounter = 1;
	Node* child = cur;
	Node* parent = cur->Parent();
	while (parent != nullptr) {
		if (parent->template IsType<ArrayNode>()) {
			assertrx_throw(pathCounter <= path.size());
			const auto subPath = path.subspan(path.size() - pathCounter);
			assertrx_throw(subPath.front().IsTagIndex());
			if (!subPath.front().IsTagIndexNotAll()) {
				const auto& values = parent->Array();
				for (size_t i = size_t(child->ParentIndex()) + 1; i < values.size(); ++i) {
					if (subPath.size() == 1) {
						return values[i];
					}
					if (Node* result = first(*values[i], subPath.subspan(1))) {
						return result;
					}
				}
			}
		}
		++pathCounter;
		child = parent;
		parent = parent->Parent();
	}
	return nullptr;
}

UpdatePathCursor::Result UpdatePathCursor::Next() {
	if (!started_) {
		started_ = true;
		current_ = findFirst(root_, path_);
	} else if (current_.status == Status::Found) {
		auto* next = getNextNodeByIndexedPath(
			current_.node, path_, iterable_,
			[&](TreeNode& node, std::span<const IndexedPathNode> subPath) { return findFirst(node, subPath).node; });
		current_ = {next, next ? Status::Found : Status::End};
	}
	return current_;
}

template <concepts::OneOf<TreeNode, const TreeNode> Node>
Node* ExistingPathCursor<Node>::findFirst(Node& node, std::span<const IndexedPathNode> path) {
	if (path.empty()) {
		throw Error(errLogic, "Cannot find an existing node: path is empty");
	}
	const auto& pathElement = path.front();
	if (pathElement.IsTagName()) {
		if (!node.template IsType<ObjectNode>()) {
			return nullptr;
		}
		Node* nodeChild = node.Object(pathElement.GetTagName());
		if (nodeChild == nullptr) {
			return nullptr;
		}
		if (path.size() == 1) {
			return nodeChild;
		} else {
			return findFirst(*nodeChild, path.subspan(1));
		}

	} else if (pathElement.IsTagIndex()) {
		if (!node.template IsType<ArrayNode>()) {
			return nullptr;
		}
		const auto& values = node.Array();
		if (pathElement.IsTagIndexNotAll()) {
			uint32_t index = pathElement.GetTagIndex().AsNumber();
			if (index >= values.size()) {
				return nullptr;
			}
			Node* n = values[index];
			if (path.size() == 1) {
				return n;
			} else {
				return findFirst(*n, path.subspan(1));
			}
		} else {
			iterable_ = true;
			for (TreeNode* value : values) {
				Node* child = value;
				if (path.size() == 1) {
					return child;
				}
				if (Node* result = findFirst(*child, path.subspan(1))) {
					return result;
				}
			}
			return nullptr;
		}
	} else {
		assertrx_throw(false);
	}
	return nullptr;
}

template <concepts::OneOf<TreeNode, const TreeNode> Node>
Node* ExistingPathCursor<Node>::Next() {
	if (!started_) {
		started_ = true;
		current_ = findFirst(root_, path_);
	} else if (current_) {
		current_ = getNextNodeByIndexedPath(current_, path_, iterable_,
											[&](Node& node, std::span<const IndexedPathNode> subPath) { return findFirst(node, subPath); });
	}
	return current_;
}

template class ExistingPathCursor<TreeNode>;
template class ExistingPathCursor<const TreeNode>;

TreeNode* GetRootVectorIndexNodeImpl(TreeNode& cur, std::span<TagName> path, IsArray isArray) {
	if (path.empty()) {
		if (cur.IsType<ValueNode>()) {
			auto& value = cur.GetValueNode();
			if (value.Value().IsNullValue()) {
				if (isArray) {
					cur.ChangeToArray();
				}
				return &cur;
			} else {
				if (isArray) {
					if (cur.Parent()->IsType<ArrayNode>()) {
						cur.Parent()->Clear();
						return cur.Parent();
					} else {
						throw Error(errLogic, "Expected an array parent for a non-null value node in an array vector index");
					}
				} else {
					return &cur;
				}
			}
		} else if (cur.IsType<ArrayNode>()) {
			if (isArray) {
				auto& a = cur.Array();
				if (a.size()) {
					return GetRootVectorIndexNodeImpl(*a[0], path, isArray);
				} else {
					return &cur;
				}
			} else {
				throw Error(errLogic, "Expected a value node for a non-array vector index, got an array node");
			}
		} else {  // ObjectNode
			if (isArray) {
				cur.ChangeToArray();
				return &cur;
			} else {
				cur.ChangeToValue();
				return &cur;
			}
		}
	} else {
		if (cur.IsType<ObjectNode>()) {
			TreeNode* obj = cur.Object(path[0]);
			if (obj) {
				return GetRootVectorIndexNodeImpl(*obj, path.subspan(1), isArray);
			} else {
				TreeNode& obj = cur.AddObject(path[0]);
				return GetRootVectorIndexNodeImpl(obj, path.subspan(1), isArray);
			}
		} else if (cur.IsType<ArrayNode>()) {
			auto& a = cur.Array();
			if (a.size() < 1) {
				throw Error(errLogic, "Cannot resolve vector index path through an empty array: {} path segment(s) remaining", path.size());
			}
			return GetRootVectorIndexNodeImpl(*a[0], path, isArray);
		} else {
			throw Error(errLogic, "Cannot resolve vector index path through a non-container node: {} path segment(s) remaining",
						path.size());
		}
	}
	return nullptr;
}

TreeNode* GetRootVectorIndexNode(TreeNode& root, const Index& index, int indexNum, const TagsMatcher& tm) {
	const auto& fieldSet = index.Fields();
	if (fieldSet.Empty()) {
		throw Error(errLogic, "Incorrect embedding config");
	}
	const auto field = fieldSet[0];
	TagsPath path;
	if (const auto* fieldPath = field.TryPath()) {
		path = *fieldPath;
	} else {
		const auto& paths = index.GetPayloadType().Field(indexNum).JsonPaths();
		if (paths.size() < 1) {
			throw Error(errLogic, "Incorrect embedding config. Path count < 1 ");
		}
		path = tm.path2tag(paths[0]);
	}
	return GetRootVectorIndexNodeImpl(root, path, index.Opts().IsArray());
}

const TreeNode* TagsPathCursor::findNext() {
	if (!iterable_) {
		return nullptr;
	}

	size_t pathCounter = 1;
	const TreeNode* child = current_;
	const TreeNode* parent = current_->Parent();

	while (parent != nullptr) {
		if (parent->IsType<ArrayNode>()) {
			assertrx_throw(pathCounter <= path_.size());
			const auto subPath = path_.subspan(path_.size() - pathCounter);
			assertrx_throw(!subPath.empty());
			const auto& values = parent->Array();
			for (size_t i = size_t(child->ParentIndex()) + 1; i < values.size(); ++i) {
				if (const TreeNode* result = findFirst(*values[i], subPath.subspan(1))) {
					return result;
				}
			}
		} else {
			++pathCounter;
		}

		child = parent;
		parent = parent->Parent();
	}

	return nullptr;
}

const TreeNode* TagsPathCursor::findFirst(const TreeNode& cur, std::span<const TagName> path) {
	if (path.empty()) {
		if (mode_ == Mode::Nodes || cur.IsType<ValueNode>()) {
			return &cur;
		}

		if (cur.IsType<ArrayNode>()) {
			iterable_ = true;
			for (const TreeNode* child : cur.Array()) {
				if (const TreeNode* result = findFirst(*child, path)) {
					return result;
				}
			}
		}
		return nullptr;
	}

	const TagName pathElement = path.front();

	if (cur.IsType<ObjectNode>()) {
		const TreeNode* child = cur.Object(pathElement);

		if (child == nullptr) {
			return nullptr;
		}
		return findFirst(*child, path.subspan(1));
	}

	if (cur.IsType<ArrayNode>()) {
		iterable_ = true;
		for (const TreeNode* child : cur.Array()) {
			if (const TreeNode* result = findFirst(*child, path)) {
				return result;
			}
		}
	}

	return nullptr;
}

const TreeNode* TagsPathCursor::Next() {
	if (!started_) {
		started_ = true;
		current_ = findFirst(root_, path_);
	} else if (current_) {
		current_ = findNext();
	}
	return current_;
}

}  // namespace reindexer
