#pragma once

#include "core/enums.h"
#include "core/key_value_type.h"
#include "core/tag_name_index.h"
#include "tools/serilize/serializer.h"
#include "tools/unaligned.h"

namespace reindexer {

class TagsMatcher;
class Variant;

class [[nodiscard]] MultidimensionalArrayChecker {
public:
	MultidimensionalArrayChecker() noexcept = default;
	~MultidimensionalArrayChecker() {
		if (parent_ && result_) {
			parent_->result_ = true;
		}
	}
	bool Result() const noexcept { return result_; }
	void SetTagsMatcher(const TagsMatcher*) const noexcept {}
	MultidimensionalArrayChecker Object() noexcept { return {*this, IsArray_False}; }
	MultidimensionalArrayChecker Object(concepts::TagNameOrIndex auto) noexcept { return Object(); }
	MultidimensionalArrayChecker Array(auto&) noexcept {
		result_ = result_ || isArray_;
		return {*this, IsArray_True};
	}
	template <typename T>
		requires std::is_trivially_copyable_v<T>
	void Array(concepts::TagNameOrIndex auto tag, unaligned::view<T> data, unsigned offset,
			   TreatAsSingleElement treatAsSingleElement = TreatAsSingleElement_False) {
		return Array(tag, data.size(), offset, treatAsSingleElement);
	}
	void Array(concepts::TagNameOrIndex auto, size_t /*array_size*/, unsigned /*offset*/,
			   TreatAsSingleElement = TreatAsSingleElement_False) {
		result_ = result_ || isArray_;
	}
	void Array(concepts::TagNameOrIndex auto, Serializer& ser, TagType tagType, int count) {
		result_ = result_ || isArray_;
		const KeyValueType kvt{tagType};
		for (int i = 0; i < count; ++i) {
			std::ignore = ser.GetRawVariant(kvt);
		}
	}
	void Null(concepts::TagNameOrIndex auto) noexcept {}
	void Put(concepts::TagNameOrIndex auto, const Variant&, int) noexcept {}

	void Object(int, auto...) = delete;
	void Object(std::nullptr_t, auto...) = delete;
	void Array(int, auto...) = delete;
	void Array(std::nullptr_t, auto...) = delete;
	void Put(std::nullptr_t, auto...) = delete;
	void Put(int, auto...) = delete;
	void Null(std::nullptr_t, auto...) = delete;
	void Null(int, auto...) = delete;

private:
	MultidimensionalArrayChecker(MultidimensionalArrayChecker& parent, IsArray isArray) noexcept : parent_{&parent}, isArray_{isArray} {}
	MultidimensionalArrayChecker* parent_{nullptr};
	IsArray isArray_{IsArray_False};
	bool result_{false};
};

}  // namespace reindexer
