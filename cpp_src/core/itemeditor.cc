#include "core/itemeditor.h"

#include <algorithm>
#include <optional>
#include <span>

#include "core/cjson/cjsontools.h"
#include "core/cjson/fields_explorer/pathfilter.h"
#include "core/embedding/embedder.h"
#include "core/embedding/upsert_embedding.h"
#include "core/item_tree/item_tree.h"
#include "core/item_tree/tree_cjson_loader.h"
#include "core/itemimpl.h"
#include "core/keyvalue/float_vector.h"
#include "core/keyvalue/p_string.h"
#include "core/keyvalue/variant.h"
#include "core/payload/fieldsset.h"
#include "core/queryresults/fields_filter.h"
#include "core/rdxcontext.h"
#include "estl/concepts.h"
#include "estl/membuf.h"
#include "function/function_parser.h"
#include "tools/errors.h"
#include "tools/scope_guard.h"

namespace reindexer {

class [[nodiscard]] ItemTreeState {
public:
	ItemTreeState(const TagsMatcher& tm, const PayloadType& pt, const ConstPayload& pl, std::string_view cjson,
				  ScalarIndexesSetT& objectScalarIndexes)
		: sourceCjson_(cjson), indexData_(pt, tm), context_(tm, pt, indexData_) {
		root_ = factory_.CreateObject(nullptr, -1, context_);
		if (sourceCjson_.empty()) {
			buildPayloadTree(pl, tm, *root_, objectScalarIndexes);
		} else {
			CjsonTreeLoader{}.Load(sourceCjson_, pl, *root_);
		}
	}

	TreeNode& Root() noexcept { return *root_; }
	ItemsTreeContext& Context() noexcept { return context_; }
	IntermediateIndexesData& IndexData() noexcept { return indexData_; }

private:
	std::string sourceCjson_;
	NodeFactory factory_;
	IntermediateIndexesData indexData_;
	ItemsTreeContext context_;
	TreeNode* root_ = nullptr;
};

const static Error kInvalidItemError{errNotValid, "Item is invalid after a mutation or materialization failure; create a new item"};

ItemEditor::ItemEditor(ItemImpl& item) noexcept : item_(item) {}
ItemEditor::~ItemEditor() = default;
Error ItemEditor::Status() const noexcept { return valid_ ? Error{} : kInvalidItemError; }
void ItemEditor::checkValid() const {
	if (!valid_) [[unlikely]] {
		throw kInvalidItemError;
	}
}
TreeNode* ItemEditor::TreeRoot() noexcept { return treeState_ ? &treeState_->Root() : nullptr; }

VariantArray ItemEditor::GetField(int field) const {
	checkValid();
	assertrx_throw(field > 0 && field < item_.payloadType_.NumFields());
	ConstPayload pl(item_.payloadType_, item_.payloadValue_);
	if (treeState_) {
		if (const auto& type = item_.payloadType_.Field(field); type.IsFloatVector()) {
			// A returned vector view must refer to item storage, rather than a temporary Variant copy.
			for (const auto& jsonPath : type.JsonPaths()) {
				const auto path = item_.tagsMatcher_.path2tag(jsonPath);
				TagsPathCursor cursor{treeState_->Root(), path};
				for (const TreeNode* node = cursor.Next(); node; node = cursor.Next()) {
					if (node->GetIndex() == field) {
						retainTreeValues(*const_cast<TreeNode*>(node));
					}
				}
			}
		}
		return GetIndexFieldData(treeState_->Root(), field, item_.payloadType_, item_.tagsMatcher_, pl);
	}
	VariantArray values;
	pl.Get(field, values);
	return values;
}

static void appendTreeFieldValue(const TreeNode& node, VariantArray& values) {
	Variant value = node.Value();
	if (node.GetIndex() == 0) {
		// Raw CJSON integers are int64; raw UUIDs are exposed as strings by BaseEncoder.
		if (value.Type().Is<KeyValueType::Int>()) {
			std::ignore = value.convert(KeyValueType::Int64{});
		} else if (value.Type().Is<KeyValueType::Uuid>()) {
			std::ignore = value.convert(KeyValueType::String{});
		}
	}
	values.emplace_back(std::move(value));
}

static void readTreeField(const TreeNode& node, const PayloadType& type, const FieldsFilter& fieldsFilter, cjson::PathFilter& pathFilter,
						  TagsPathWithSubscripts& path, VariantArray& values) {
	if (!fieldsFilter.Match(path)) {
		return;
	}
	if (node.GetIndex() > 0 && type.Field(node.GetIndex()).IsFloatVector()) {
		const auto* value = node.GetIf<ValueNode>();
		if (!value || !value->Value().IsNullValue()) {
			// GetByJsonPath uses a regular-fields filter, which excludes vector references.
			return;
		}
	}
	const bool isArrayElement = node.Parent() && node.Parent()->IsType<ArrayNode>();
	auto step = isArrayElement ? pathFilter.Step(TagIndex{node.ParentIndex()})
							   : pathFilter.Step(node.Parent() ? TagName{node.ParentIndex()} : TagName::Empty());
	if (const auto* object = node.GetIf<ObjectNode>()) {
		if (pathFilter.ExactMatch()) {
			values.MarkObject();
		}
		for (const auto& [child, tag] : *object) {
			if (child) {
				TagsPathScope scope{path, tag};
				readTreeField(*child, type, fieldsFilter, pathFilter, path, values);
			}
		}
	} else if (const auto* array = node.GetIf<ArrayNode>()) {
		const auto& children = array->Values();
		if (array->Homogeneous() && !children.empty() && node.GetIndex() == 0 &&
			children.front()->Value().Type().Is<KeyValueType::Uuid>()) {
			// BaseEncoder emits raw UUID arrays through an array builder with unnamed values.
			std::ignore = values.MarkArray();
			if (pathFilter.Match()) {
				for (const TreeNode* child : children) {
					appendTreeFieldValue(*child, values);
				}
			}
			return;
		}
		const auto index = pathFilter.GetArrayIndex();
		if (node.GetIndex() > 0 || (array->Homogeneous() && !children.empty())) {
			step.InitArray();
			if (!pathFilter.Match()) {
				return;
			}
			std::ignore = values.MarkArray();
			if (index.IsAll()) {
				for (const TreeNode* child : children) {
					appendTreeFieldValue(*child, values);
				}
			} else if (index.AsNumber() < children.size()) {
				appendTreeFieldValue(*children[index.AsNumber()], values);
			}
		} else {
			std::ignore = values.MarkArray();
			const auto visitChild = [&](size_t i) {
				TagsPathScope scope{path, TagIndex{i}};
				readTreeField(*children[i], type, fieldsFilter, pathFilter, path, values);
			};
			if (index.IsAll()) {
				for (size_t i = 0; i < children.size(); ++i) {
					visitChild(i);
				}
			} else if (index.AsNumber() < children.size()) {
				visitChild(index.AsNumber());
			}
		}
	} else if (pathFilter.Match()) {
		appendTreeFieldValue(node, values);
	}
}

VariantArray ItemEditor::GetField(std::string_view jsonPath) {
	checkValid();
	VariantArray values;
	if (treeState_) {
		const auto tagsPath = item_.tagsMatcher_.path2indexedtag(jsonPath);
		if (!tagsPath.empty()) {
			const auto fieldsFilter = FieldsFilter::FromPath(tagsPath);
			cjson::PathFilter pathFilter{tagsPath};
			TagsPathWithSubscripts path;
			readTreeField(treeState_->Root(), item_.payloadType_, fieldsFilter, pathFilter, path, values);
		}
	} else {
		Materialize().GetConstPayload().GetByJsonPath(jsonPath, item_.tagsMatcher_, values, KeyValueType::Undefined{});
	}
	return values;
}

void ItemEditor::SetField(int field, VariantArray&& values) try {
	checkValid();
	if (field == 0) [[unlikely]] {
		throw Error(errLogic, "Unable to set internal tuple field");
	}
	if (field < 0 || field >= item_.payloadType_.NumFields()) [[unlikely]] {
		throw Error(errLogic, "Unable to set field by number: field {} is out of range", field);
	}
	const auto& ptField = item_.payloadType_.Field(field);
	if (ptField.JsonPaths().size() > 1) [[unlikely]] {
		throw Error(errLogic, "Unable to set field '{}' by number: field has multiple JSON paths", ptField.Name());
	}
	validateScalarValues(values);
	item_.cjson_ = {};

	if (!CanSetFieldDirectly(item_, field, values, HasPendingTreeChanges())) {
		for (auto& value : values) {
			if (!item_.unsafe_ && ptField.Type().Is<KeyValueType::String>() && value.IsNullValue()) {
				// Preserve null-to-string conversion; convert() leaves null unchanged.
				value = Variant{"null"};
			} else {
				std::ignore = value.convert(ptField.Type());
			}
		}
		SetField(ptField.JsonPaths()[0], std::move(values));
	} else {
		setPayloadField(field, values);
		const bool scalar = !ptField.IsArray() || (!ptField.IsFloatVector() && !values.IsArrayValue());
		item_.objectScalarIndexes_.set(field, scalar);
		needsTuple_ |= ptField.IsArray() && scalar;
	}
} catch (...) {
	valid_ = false;
	throw;
}

namespace {
// Leave the reader at the field's value. Only object ancestors can be preserved by SetField.
std::optional<ctag> findCjsonField(Serializer& rdser, std::span<const TagName> path) {
	for (ctag tag = rdser.GetCTag(); tag != kCTagEnd; tag = rdser.GetCTag()) {
		if (tag.Name() != path.front()) {
			skipCjsonTag(tag, rdser);
			continue;
		}
		if (path.size() == 1) {
			return tag;
		}
		if (tag.Type() != TAG_OBJECT || tag.Field() >= 0) {
			return std::nullopt;
		}
		return findCjsonField(rdser, path.subspan(1));
	}
	return std::nullopt;
}
}  // namespace

bool ItemEditor::CanSetFieldDirectly(const ItemImpl& item, int field, const VariantArray& values, bool hasPendingTreeChanges) {
	if (hasPendingTreeChanges) {
		return false;
	}
	if (std::ranges::any_of(values, [](const Variant& value) { return value.IsNullValue(); })) {
		return false;
	}
	const bool isArray = values.IsArrayValue();
	const auto& ptField = item.payloadType_.Field(field);
	const ConstPayload pl(item.payloadType_, item.payloadValue_);
	if (ptField.IsFloatVector() &&
		std::ranges::any_of(values, [](const Variant& value) { return !value.Type().Is<KeyValueType::FloatVector>(); })) {
		return false;
	}
	const auto cjsonValue = pl.Get(0, 0);
	const std::string_view tuple(cjsonValue);
	if (tuple.empty()) {
		// The first tuple will be built from the final payload, so its sizes are not fixed yet.
		if (ptField.IsArray()) {
			return isArray || (values.size() == 1 && ptField.ArrayDims() == 0 && values.front().Type().IsSame(ptField.Type()));
		}
		return ptField.IsFloatVector() ? values.size() <= 1 : values.size() == 1 && !isArray;
	}
	if (!ptField.IsArray()) {
		if (!item.objectScalarIndexes_.test(field)) {
			return false;
		}
		if (ptField.IsFloatVector()) {
			if (values.size() > 1) {
				return false;
			}
			const auto dimension = values.empty() ? FloatVectorDimension{} : values.front().As<ConstFloatVectorView>().Dimension();
			return pl.Get(field, 0).As<ConstFloatVectorView>().Dimension() == dimension;
		}
		return values.size() == 1 && !isArray;
	}
	if (values.size() != size_t(pl.GetFieldLen(field)) || (!isArray && values.size() != 1)) {
		return false;
	}
	const auto path = item.tagsMatcher_.path2tag(ptField.JsonPaths()[0]);
	if (path.empty()) {
		return false;
	}
	Serializer rdser(tuple);
	[[maybe_unused]] const auto rootTag = rdser.GetCTag();
	assertrx_throw(rootTag.Type() == TAG_OBJECT);
	const auto tag = findCjsonField(rdser, path);
	if (!tag) {
		return false;
	}
	if (ptField.IsFloatVector()) {
		const auto matchesVector = [&](ctag vectorTag, const Variant& value) {
			return vectorTag.Field() == field && vectorTag.Type() == TAG_ARRAY &&
				   rdser.GetVarUInt() == value.As<ConstFloatVectorView>().Dimension().Value();
		};
		if (!isArray) {
			return matchesVector(*tag, values.front());
		}
		if (tag->Type() != TAG_ARRAY || tag->Field() >= 0) {
			return false;
		}
		const auto arrayTag = rdser.GetCArrayTag();
		if (arrayTag.Count() != values.size() || (!values.empty() && arrayTag.Type() != TAG_OBJECT)) {
			return false;
		}
		for (const auto& value : values) {
			if (!matchesVector(rdser.GetCTag(), value)) {
				return false;
			}
		}
		return true;
	}
	if (isArray) {
		return tag->Field() == field && tag->Type() == TAG_ARRAY && rdser.GetVarUInt() == values.size();
	}
	return tag->Field() == field && tag->Type() == ptField.Type().ToTagType();
}

void ItemEditor::setPayloadField(int field, VariantArray& values) {
	const auto& ptField = item_.payloadType_.Field(field);
	for (auto& value : values) {
		if (item_.unsafe_ || !ptField.Type().Is<KeyValueType::String>()) {
			std::ignore = value.convert(ptField.Type());
		}
		// Unsafe borrows external buffers, but owners held by temporary variants must survive this assignment.
		if (ptField.Type().Is<KeyValueType::String>() && (!item_.unsafe_ || value.OwnsHeap())) {
			if (!item_.holder_) {
				item_.holder_ = std::make_unique<ItemImplRawData::HolderT>();
			}
			auto& back = item_.holder_->emplace_back(value.As<key_string>());
			value = Variant(p_string{back});
		} else if (ptField.IsFloatVector() && (!item_.unsafe_ || value.OwnsHeap())) {
			const auto view = value.As<ConstFloatVectorView>();
			// Move owned data; copy a borrowed view only in safe mode.
			if (!view.IsStripped() && item_.floatVectorsHolder_.Add(FloatVector{std::move(value)})) {
				value = Variant(item_.floatVectorsHolder_.Back());
			}
		}
	}
	item_.payloadValue_.Clone();
	Payload pl(item_.payloadType_, item_.payloadValue_);
	pl.Set(field, values, Append_False);
}

void ItemEditor::SetField(std::string_view jsonPath, VariantArray&& keys) try {
	checkValid();
	const auto tagsPath = item_.tagsMatcher_.path2indexedtag(jsonPath, CanAddField_True);
	validateScalarValues(keys);
	setTreeValue(tagsPath, keys);
	item_.cjson_ = {};
} catch (...) {
	valid_ = false;
	throw;
}

void ItemEditor::ensureTree() {
	if (treeState_) {
		return;
	}
	const ConstPayload pl(item_.payloadType_, item_.payloadValue_);
	const auto cjsonValue = pl.Get(0, 0);
	treeState_ = std::make_unique<ItemTreeState>(item_.tagsMatcher_, item_.payloadType_, pl, std::string_view(cjsonValue),
												 item_.objectScalarIndexes_);
}

void ItemEditor::setTreeValue(const TagsPathWithSubscripts& tagsPath, VariantArray& keys) {
	if (tagsPath.empty()) {
		throw Error(errLogic, "Number of fields for update should be > 0");
	}
	if (tagsPath.back().IsTagIndex()) {
		if (keys.empty()) {
			throw Error(errParams, "Array item should not be an empty value");
		}
		if (keys.IsArrayValue()) {
			throw Error(errParams, "Unable to update array's element with array-value");
		}
	}

	ensureTree();
	TreeNode& root = treeState_->Root();
	UpdatePathCursor cursor{root, tagsPath, treeState_->Context()};
	auto [node, status] = cursor.Next();
	if (status == UpdatePathCursor::Status::PathNotFound) {
		throw Error(errParams, "Requested field or array's index was not found");
	}
	if (status == UpdatePathCursor::Status::End) {
		return;
	}

	VariantArray values;
	values.reserve(keys.size());
	if (keys.IsArrayValue()) {
		std::ignore = values.MarkArray();
	}
	for (Variant& value : keys) {
		if (value.Type().Is<KeyValueType::String>() && (!item_.unsafe_ || value.OwnsHeap())) {
			if (!item_.holder_) {
				item_.holder_ = std::make_unique<ItemImplRawData::HolderT>();
			}
			auto& stored = item_.holder_->emplace_back(value.As<key_string>());
			values.emplace_back(p_string{stored});
		} else if (value.Type().Is<KeyValueType::FloatVector>() && (!item_.unsafe_ || value.OwnsHeap())) {
			const auto view = value.As<ConstFloatVectorView>();
			if (!view.IsStripped() && item_.floatVectorsHolder_.Add(FloatVector{std::move(value)})) {
				values.emplace_back(item_.floatVectorsHolder_.Back());
			} else {
				values.emplace_back(value);
			}
		} else {
			values.emplace_back(value);
		}
	}

	for (; node; node = cursor.Next().node) {
		node->ResolveIndexByPath();
		const int index = node->GetIndex();
		if (index > 0 && item_.payloadType_.Field(index).IsFloatVector()) {
			const auto& field = item_.payloadType_.Field(index);
			SetTreeNodeFloatVectors(*node, values, field, index, field.IsArray() && values.IsArrayValue());
		} else {
			SetTreeNodeValue(*node, values, item_.payloadType_, item_.tagsMatcher_);
		}
	}
	root.NormalizeMarkedArrays();
}

namespace {
bool isFieldEmpty(const VariantArray& values) {
	return values.empty() || values.front().IsNullValue() || values.front().As<ConstFloatVectorView>().IsEmpty();
}

bool checkEmbedderAllowed(const VariantArray& values, const UpsertEmbedder& embedder) {
	switch (embedder.Strategy()) {
		case EmbedderConfig::Strategy::Always:
			return true;
		case EmbedderConfig::Strategy::EmptyOnly:
			return isFieldEmpty(values);
		case EmbedderConfig::Strategy::Strict:
			if (!isFieldEmpty(values)) {
				throw Error{errConflict,
							"Vector field '{}' must not contain a non-empty data if strict strategy for auto-embedding is configured",
							embedder.FieldName()};
			}
			return true;
	}
	return false;
}

int checkEmbedderCalcField(const PayloadType& payloadType, std::string_view indexName, std::string_view fieldName) {
	int fieldId = 0;
	if (!payloadType.FieldByName(fieldName, fieldId)) {
		throw Error(errLogic,
					"Cannot automatically embed value in index field named '{}'. The auxiliary field '{}' was not found or is a composite "
					"or sparse field. Embedding is supported only for scalar index fields",
					indexName, fieldName);
	}
	return fieldId;
}
}  // namespace

void ItemEditor::Embed(const RdxContext& ctx) try {
	checkValid();
	std::bitset<kMaxIndexes> skipFieldsEmbed;
	bool needReturn = false;
	size_t i = 0;
	while (i < item_.precepts_.size()) {
		auto sqlFunc = functions::FunctionParser::Parse(item_.precepts_[i]);
		if (sqlFunc.field == "*" && sqlFunc.funcName == "skip_embedding") {
			item_.precepts_.erase(item_.precepts_.begin() + i);
			needReturn = true;
		} else if (sqlFunc.funcName == "skip_embedding") {
			int fieldId = item_.payloadType_.FieldByName(sqlFunc.field);
			std::shared_ptr<const UpsertEmbedder> embedder = item_.payloadType_.Field(fieldId).UpsertEmbedder();
			if (!embedder) {
				throw Error{errLogic, "'skip_embedding' posible only on float vector index", sqlFunc.field};
			}
			skipFieldsEmbed.set(fieldId, true);
			item_.precepts_.erase(item_.precepts_.begin() + i);
		} else {
			++i;
		}
	}
	if (needReturn) {
		return;
	}
	try {
		if (!treeState_) {
			item_.payloadValue_.Clone();
		}
		auto getField = [&](int field) { return GetField(field); };

		const auto unsafe = item_.unsafe_;
		item_.unsafe_ = false;
		auto restoreUnsafe = MakeScopeGuard([&]() noexcept { item_.unsafe_ = unsafe; });

		UpsertEmbeddingBuffers buffers;
		for (int field = 1, numFields = item_.payloadType_.NumFields(); field < numFields; ++field) {
			auto embedder = item_.payloadType_.Field(field).UpsertEmbedder();
			if (!embedder || skipFieldsEmbed.test(field)) {
				continue;
			}
			ThrowOnCancel(ctx);

			int fieldId = item_.payloadType_.FieldByName(embedder->FieldName());
			if (!checkEmbedderAllowed(getField(fieldId), *embedder)) {
				continue;
			}

			auto getSource = [&](std::string_view sourceField) {
				int sourceFieldId = checkEmbedderCalcField(item_.payloadType_, embedder->FieldName(), sourceField);
				return getField(sourceFieldId);
			};
			VariantArray values = CalculateUpsertEmbedding(*embedder, ctx, item_.payloadType_.Field(fieldId).IsArray(), getSource, buffers);
			if (item_.payloadType_.Field(fieldId).IsArray()) {
				std::ignore = values.MarkArray();
			}
			SetField(fieldId, std::move(values));
		}
	} catch (Error& err) {
		if (err.code() == errTimeout || err.code() == errCanceled) {
			throw Error{err.code(), "Embedding service is unavailable (request was canceled/timed out)"};
		}
		throw err;
	} catch (...) {
		throw Error{errLogic, "Unknown error in embedders"};
	}
} catch (...) {
	valid_ = false;
	throw;
}
void ItemEditor::retainTreeValues(TreeNode& node) const {
	if (const auto* object = node.GetIf<ObjectNode>()) {
		for (const auto& [child, tag] : *object) {
			(void)tag;
			if (child) {
				retainTreeValues(*child);
			}
		}
	} else if (const auto* array = node.GetIf<ArrayNode>()) {
		for (auto* child : array->Values()) {
			retainTreeValues(*child);
		}
	} else if (node.GetIndex() > 0) {
		auto& valueNode = node.GetValueNode();
		Variant& value = valueNode.Value();
		if (!value.OwnsHeap()) {
			return;
		}
		// Conversion and JSON loading may create owning values inside the tree.
		// Payload stores views, so their owners must survive destruction of the arena.
		if (value.Type().Is<KeyValueType::String>()) {
			if (!item_.holder_) {
				item_.holder_ = std::make_unique<ItemImplRawData::HolderT>();
			}
			auto& stored = item_.holder_->emplace_back(value.As<key_string>());
			valueNode.SetValue(Variant{p_string{stored}});
		} else if (value.Type().Is<KeyValueType::FloatVector>()) {
			FloatVector owned{std::move(value)};
			// GetField() also retains values: keep the node intact if growing the holder fails.
			auto restoreValue = MakeScopeGuard([&valueNode, &owned]() noexcept { valueNode.SetValue(Variant{std::move(owned)}); });
			[[maybe_unused]] const bool added = item_.floatVectorsHolder_.Add(std::move(owned));
			restoreValue.Disable();
			assertrx_throw(added);
			valueNode.SetValue(Variant{item_.floatVectorsHolder_.Back()});
		}
	}
}

ItemImpl& ItemEditor::Materialize() try {
	checkValid();
	if (!treeState_) {
		if (needsTuple_) {
			// Payload alone does not distinguish an indexed scalar from a one-element array.
			item_.BuildTupleIfEmpty();
			needsTuple_ = false;
		}
		return item_;
	}

	auto& root = treeState_->Root();
	root.NormalizeMarkedArrays();
	retainTreeValues(root);

	// Detach shared data; reuse the buffer when this item is its sole owner.
	item_.payloadValue_.Clone();
	Payload payload(item_.payloadType_, item_.payloadValue_);
	payload.Reset();

	WrSerializer tuple;
	tuple.PutUInt32(0);
	ScalarIndexesSetT scalarIndexes;
	std::vector<IndexedArrayData> arrayBuf;
	root.GetCJSON(tuple, payload, TagName::Empty(), arrayBuf, scalarIndexes);

	// Keep the old tuple alive until the tree has been fully encoded.
	MemBuf newTupleData = tuple.DetachLStr(Shrink_False);
	payload.Set(0, Variant(p_string(reinterpret_cast<const l_string_hdr*>(newTupleData.Get())), Variant::noHold));
	item_.tupleData_ = std::move(newTupleData);
	item_.objectScalarIndexes_ = scalarIndexes;
	item_.cjson_ = {};
	treeState_.reset();
	needsTuple_ = false;

	return item_;
} catch (...) {
	valid_ = false;
	throw;
}

void ItemEditor::validateScalarValues(const VariantArray& values) {
	for (const auto& value : values) {
		value.Type().EvaluateOneOf(
			[](concepts::OneOf<KeyValueType::Int, KeyValueType::Int64, KeyValueType::Double, KeyValueType::Float, KeyValueType::Bool,
							   KeyValueType::String, KeyValueType::Uuid, KeyValueType::Null, KeyValueType::Undefined,
							   KeyValueType::FloatVector> auto) {},
			[](KeyValueType::Tuple) {
				throw Error(errParams, "Unable to use 'tuple'-value (array of arrays, array of points, etc) to modify item");
			},
			[](KeyValueType::Composite) {
				throw Error(errParams, "Unable to use 'composite'-value (object, array of objects, etc) to modify item");
			});
	}
}

}  // namespace reindexer
