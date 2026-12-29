#include "core/item.h"
#include "core/itemeditor.h"
#include "core/itemimpl.h"
#include "core/keyvalue/float_vector.h"
#include "core/keyvalue/p_string.h"
#include "core/tag_name_index.h"
// NOLINTNEXTLINE(misc-include-cleaner)
#include "core/namespace/namespace.h"
#include "tools/assertrx.h"
#include "tools/catch_and_return.h"

namespace reindexer {

namespace {
void holdFieldValue(Variant& value) {
	if (value.Type().Is<KeyValueType::FloatVector>() && value.As<ConstFloatVectorView>().IsStripped()) {
		// A stripped vector contains only its dimension, with no buffer to retain.
		return;
	}
	std::ignore = value.EnsureHold();
}
}  // namespace

Item::Item() noexcept : impl_(nullptr), status_(errNotValid) {}

Item::Item(ItemImpl* impl) noexcept : impl_(impl) {}

Item::Item(const Error& err) noexcept : impl_(nullptr), status_(err) {}

Item::Item(ItemImpl* impl, std::shared_ptr<const FieldsFilter> fieldsFilter) : Item{impl} {
	if (impl_) {
		impl_->fieldsFilter_ = std::move(fieldsFilter);
	}
}
Item::Item(PayloadType pt, PayloadValue pv, const TagsMatcher& tm, std::shared_ptr<const Schema> schema,
		   std::shared_ptr<const FieldsFilter> fieldsFilter)
	: Item(new ItemImpl(std::move(pt), std::move(pv), tm, std::move(schema), std::move(fieldsFilter))) {}

Item::Item(Item&& other) noexcept
	: impl_(other.impl_), editor_(std::move(other.editor_)), status_(std::move(other.status_)), id_(other.id_) {
	other.impl_ = nullptr;
}

Item& Item::operator=(Item&& other) noexcept {
	if (&other != this) {
		resetEditor();
		if (impl_) {
			auto ns = impl_->GetNamespace().lock();
			if (ns) {
				try {
					ns->ToPool(impl_);
					// NOLINTBEGIN(bugprone-empty-catch)
				} catch (...) {
					assertrx_dbg(false);
				}
				// NOLINTEND(bugprone-empty-catch)
				impl_ = nullptr;
			}
		}
		delete impl_;
		impl_ = other.impl_;
		editor_ = std::move(other.editor_);
		status_ = std::move(other.status_);
		id_ = other.id_;
		other.impl_ = nullptr;
	}
	return *this;
}

ItemEditor& Item::editor() {
	checkValid();
	if (!editor_) {
		editor_.reset(new ItemEditor(*impl_));
	}
	return *editor_;
}

void Item::resetEditor() noexcept { editor_.reset(); }

Error Item::Status() const noexcept { return status_.ok() && editor_ ? editor_->Status() : status_; }

void Item::checkValid() const {
	if (auto err = Status(); !err.ok()) [[unlikely]] {
		throw err;
	}
}

ItemImpl& Item::getImpl() const {
	checkValid();
	return editor_ ? editor_->Materialize() : *impl_;
}

std::string_view Item::ConstFieldRef::Name() const { return field_ >= 0 ? item_->impl_->Type().Field(field_).Name() : jsonPath(); }

template <>
Point Item::ConstFieldRef::As<Point>() const {
	auto va = (operator VariantArray());
	if (va.size() != 2) {
		throw Error(errParams, "Unable to convert field with {} scalar values to 2D Point", va.size());
	}
	return Point(va[0].As<double>(), va[1].As<double>());
}

Item::ConstFieldRef::operator Variant() const {
	auto value = readValue();
	holdFieldValue(value);
	return value;
}

Item::ConstFieldRef::operator VariantArray() const {
	auto values = readValues();
	for (auto& value : values) {
		holdFieldValue(value);
	}
	return values;
}

std::string_view Item::ConstFieldRef::getStringView() const {
	const auto values = readValues();
	if (values.IsObjectValue()) {
		throw Error(errParams, "Can't get string_view from object field '{}'", Name());
	}
	if (values.size() != 1) {
		throw Error(errParams, "Invalid array access");
	}
	const auto& value = values.front();
	if (!value.Type().Is<KeyValueType::String>()) {
		throw Error(errParams, "Can't get string_view from field '{}' of type '{}'", Name(), value.Type().Name());
	}
	return std::string_view(value);
}

Variant Item::ConstFieldRef::readValue() const {
	VariantArray values = readValues();
	if (values.size() != 1) {
		throw Error(errParams, "Invalid array access");
	}
	return std::move(values.front());
}

VariantArray Item::ConstFieldRef::readValues() const {
	throwIfNotSet();
	item_->checkValid();
	if (item_->editor_ && field_ != 0) {
		return field_ > 0 ? item_->editor_->GetField(field_) : item_->editor_->GetField(jsonPath());
	}
	// Reading the internal tuple requires the serialized form of pending changes.
	ItemImpl& impl = field_ == 0 ? item_->getImpl() : *item_->impl_;
	if (field_ >= 0) {
		VariantArray values;
		impl.GetPayload().Get(field_, values);
		return values;
	}
	return impl.GetValueByJSONPath(jsonPath());
}

void Item::ConstFieldRef::throwIfNotSet() const {
	if (notSet_) {
		throw Error{errParams, "Field {} is not set", Name()};
	}
}

KeyValueType Item::GetIndexType(int field) const noexcept {
	if (!impl_ || field < 0 || field >= impl_->Type().NumFields()) {
		return KeyValueType::Undefined{};
	}
	return impl_->Type().Field(field).Type();
}

void Item::FieldRef::throwIfAssignFieldMultyJsonPath() const {
	int field = field_ >= 0 ? field_ : item_->impl_->Type()->FieldByJsonPath(jsonPath());

	if (field < 0) {
		return;
	}

	if (auto& fieldPl = item_->impl_->Type().Field(field); fieldPl.JsonPaths().size() > 1) {
		throw Error(errLogic, "It is not allowed to use fields with multiple json paths in the Item::operator[]. Index name = `{}`",
					fieldPl.Name());
	}
}

Item::FieldRef& Item::FieldRef::operator=(Variant kr) {
	throwIfAssignFieldMultyJsonPath();
	assertrx_throw(field_ != 0);
	auto& item = mutableItem();
	if (field_ > 0) {
		item.editor().SetField(field_, VariantArray{std::move(kr)});
	} else {
		item.editor().SetField(jsonPath(), VariantArray{std::move(kr)});
	}

	return *this;
}

Item::FieldRef& Item::FieldRef::operator=(const char* str) { return operator=(p_string(str)); }
Item::FieldRef& Item::FieldRef::operator=(const std::string& str) { return operator=(p_string(&str)); }

Item::FieldRef& Item::FieldRef::operator=(VariantArray krs) {
	throwIfAssignFieldMultyJsonPath();

	auto& item = mutableItem();
	if (field_ >= 0) {
		item.editor().SetField(field_, std::move(krs));
	} else {
		item.editor().SetField(jsonPath(), std::move(krs));
	}
	return *this;
}

template <typename T>
Item::FieldRef& Item::FieldRef::operator=(std::span<const T> arr) try {
	auto& item = mutableItem();
	item.checkValid();
	auto values = VariantArray::Create(arr);
	std::ignore = values.MarkArray();
	return operator=(std::move(values));
} catch (...) {
	mutableItem().status_ = Error{errNotValid, "Item is invalid after a field assignment failure; create a new item"};
	throw;
}

Item::~Item() {
	resetEditor();
	if (impl_) {
		auto ns = impl_->GetNamespace().lock();
		if (ns) {
			try {
				ns->ToPool(impl_);
				// NOLINTBEGIN(bugprone-empty-catch)
			} catch (...) {
				assertrx_dbg(false);
			}
			// NOLINTEND(bugprone-empty-catch)
		} else {
			delete impl_;
		}
	}
}

Error Item::FromJSON(std::string_view slice, char** endp, bool pkOnly) & noexcept try {
	checkValid();
	resetEditor();
	return impl_->FromJSON(slice, endp, pkOnly);
} CATCH_AND_RETURN

Error Item::FromCJSON(std::string_view slice, bool pkOnly) & noexcept {
	try {
		checkValid();
		resetEditor();
		impl_->FromCJSON(slice, pkOnly);
	} CATCH_AND_RETURN;
	return {};
}
void Item::FromCJSONImpl(std::string_view slice, bool pkOnly) & {
	checkValid();
	resetEditor();
	impl_->FromCJSON(slice, pkOnly);
}

std::string_view Item::GetCJSON(bool withTagsMatcher) { return getImpl().GetCJSON(WithTagsMatcher(withTagsMatcher)); }

std::string_view Item::GetJSON() { return getImpl().GetJSON(); }

Error Item::FromMsgPack(std::string_view buf, size_t& offset) & noexcept try {
	checkValid();
	resetEditor();
	return impl_->FromMsgPack(buf, offset);
} CATCH_AND_RETURN

Error Item::FromProtobuf(std::string_view sbuf) & noexcept try {
	checkValid();
	resetEditor();
	return impl_->FromProtobuf(sbuf);
} CATCH_AND_RETURN

Error Item::GetMsgPack(WrSerializer& wrser) & noexcept { RETURN_RESULT_NOEXCEPT(getImpl().GetMsgPack(wrser)); }

std::string_view Item::GetMsgPack() & { return getImpl().GetMsgPack(); }

Error Item::GetProtobuf(WrSerializer& wrser) & noexcept { RETURN_RESULT_NOEXCEPT(getImpl().GetProtobuf(wrser)); }

int Item::NumFields() const { return impl_->Type().NumFields(); }

Item::FieldRef Item::operator[](int field) {
	if (field < 0 || field >= impl_->Type().NumFields()) [[unlikely]] {
		throw Error(errLogic, "Item::operator[] requires indexed field. Values range: [0; {}]", impl_->Type().NumFields());
	}
	const bool notSet = impl_->Type().Field(field).Type().Is<KeyValueType::FloatVector>() && impl_->fieldsFilter_ &&
						!impl_->fieldsFilter_->ContainsVector(field);
	return FieldRef(field, this, notSet);
}

Item::ConstFieldRef Item::operator[](int field) const {
	if (field < 0 || field >= impl_->Type().NumFields()) [[unlikely]] {
		throw Error(errLogic, "Item::operator[] requires indexed field. Values range: [0; {}]", impl_->Type().NumFields());
	}
	const bool notSet = impl_->Type().Field(field).Type().Is<KeyValueType::FloatVector>() && impl_->fieldsFilter_ &&
						!impl_->fieldsFilter_->ContainsVector(field);
	return ConstFieldRef(field, this, notSet);
}

Item::FieldRef Item::operator[](std::string_view name) { return fieldRefByNameOrJsonPath(name); }

Item::ConstFieldRef Item::operator[](std::string_view name) const { return constFieldRefByNameOrJsonPath(name); }

Item::FieldRef Item::fieldRefByNameOrJsonPath(std::string_view name) {
	ItemImpl& impl = *impl_;
	int field = 0;

	if (!impl.Type().FieldByName(name, field)) {
		field = impl.Type()->FieldByJsonPath(name);
		if (field > 0 && impl.Type().Field(field).JsonPaths().size() > 1) {
			return FieldRef(name, this, false);
		}
	}

	if (field > 0) {
		const bool notSet = impl.Type().Field(field).Type().Is<KeyValueType::FloatVector>() && impl.fieldsFilter_ &&
							!impl.fieldsFilter_->ContainsVector(field);
		return FieldRef(field, this, notSet);
	} else {
		const auto& sparseIndexes = impl.tagsMatcher().SparseIndexes();
		if (auto it = std::find_if(sparseIndexes.begin(), sparseIndexes.end(), [&name](const auto& data) { return data.name == name; });
			it != sparseIndexes.end()) {
			return FieldRef(impl.tagsMatcher().Path2Name(it->paths[0]), this, false);
		}
		return FieldRef(name, this, false);
	}
}

Item::ConstFieldRef Item::constFieldRefByNameOrJsonPath(std::string_view name) const {
	ItemImpl& impl = *impl_;
	int field = 0;
	if (!impl.Type().FieldByName(name, field)) {
		field = impl.Type()->FieldByJsonPath(name);
		if (field > 0 && impl.Type().Field(field).JsonPaths().size() > 1) {
			return ConstFieldRef(name, this, false);
		}
	}
	if (field > 0) {
		const bool notSet = impl.Type().Field(field).Type().Is<KeyValueType::FloatVector>() && impl.fieldsFilter_ &&
							!impl.fieldsFilter_->ContainsVector(field);
		return ConstFieldRef(field, this, notSet);
	} else {
		const auto& sparseIndexes = impl.tagsMatcher().SparseIndexes();
		if (auto it = std::find_if(sparseIndexes.begin(), sparseIndexes.end(), [&name](const auto& data) { return data.name == name; });
			it != sparseIndexes.end()) {
			return ConstFieldRef(impl.tagsMatcher().Path2Name(it->paths[0]), this, false);
		}
		return ConstFieldRef(name, this, false);
	}
}

void Item::Embed(const RdxContext& ctx) {
	checkValid();
	if (impl_->GetPrecepts().empty()) {
		const auto& type = impl_->Type();
		bool hasEmbedder = false;
		for (int field = 1, numFields = type.NumFields(); field < numFields; ++field) {
			if (type.Field(field).UpsertEmbedder()) {
				hasEmbedder = true;
				break;
			}
		}
		if (!hasEmbedder) {
			return;
		}
	}
	editor().Embed(ctx);
}

TagName Item::GetFieldTag(std::string_view name) const { return impl_->NameTag(name); }
int Item::GetFieldIndex(std::string_view name) const { return impl_->FieldIndex(name); }
size_t Item::GetFieldSize(const FieldsSet& fields) const { return getImpl().GetConstPayload().GetFieldSize(fields); }
size_t Item::GetFieldSize(std::string_view jsonPath) const {
	return getImpl().GetConstPayload().GetFieldSize(jsonPath, impl_->tagsMatcher());
}
FieldsSet Item::PkFields() const { return impl_->PkFields(); }
void Item::SetPrecepts(std::vector<std::string> precepts) & {
	checkValid();
	impl_->SetPrecepts(std::move(precepts));
}
bool Item::IsTagsUpdated() const noexcept { return impl_->tagsMatcher().isUpdated(); }
int Item::GetStateToken() const noexcept { return impl_->tagsMatcher().stateToken(); }

Item& Item::Unsafe(bool enable) & noexcept {
	impl_->Unsafe(enable);
	return *this;
}

lsn_t Item::GetLSN() {
	auto& impl = getImpl();
	return impl.RealValue().IsFree() ? impl.Value().GetLSN() : impl.RealValue().GetLSN();
}
void Item::setLSN(lsn_t lsn) {
	auto& impl = getImpl();
	impl.RealValue().IsFree() ? impl.Value().SetLSN(lsn) : impl.RealValue().SetLSN(lsn);
}

template Item::FieldRef& Item::FieldRef::operator=(std::span<const int> arr);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const int64_t> arr);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const std::string> arr);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const double>);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const Uuid>);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const FloatVector>);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const FloatVectorView>);
template Item::FieldRef& Item::FieldRef::operator=(std::span<const ConstFloatVectorView>);

}  // namespace reindexer
