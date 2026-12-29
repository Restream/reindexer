#pragma once

#include "comparator_not_indexed_distinct.h"
#include "const.h"
#include "core/id_type.h"
#include "core/keyvalue/condition_comparison.h"
#include "core/keyvalue/geometry.h"
#include "core/keyvalue/relaxed_allset.h"
#include "core/keyvalue/relaxed_variant_hash.h"
#include "core/nsselecter/comparator/helpers.h"
#include "core/payload/payloadiface.h"
#include "core/payload/payloadtype.h"
#include "estl/multihash_set.h"
#include "tools/string_regexp_functions.h"
#include "tools/stringstools.h"

namespace reindexer {

namespace comparators {

template <CondType Cond>
class [[nodiscard]] ComparatorNotIndexedImplBase {
protected:
	ComparatorNotIndexedImplBase(const VariantArray&);
	size_t ApproximateHeapSize() const noexcept { return value_.HeldHeapSize(); }

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const Variant& v) const {
		if constexpr (Cond == CondEq) {
			return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value_) ==
				   ComparationResult::Eq;
		} else if constexpr (Cond == CondLt) {
			return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value_) ==
				   ComparationResult::Lt;
		} else if constexpr (Cond == CondLe) {
			return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value_) &
				   ComparationResult::Le;
		} else if constexpr (Cond == CondGt) {
			return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value_) ==
				   ComparationResult::Gt;
		} else if constexpr (Cond == CondGe) {
			return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value_) &
				   ComparationResult::Ge;
		} else {
			static_assert(Cond == CondEq || Cond == CondLt || Cond == CondLe || Cond == CondGt || Cond == CondGe);
		}
	}

private:
	Variant value_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImplBase<CondRange> {
protected:
	ComparatorNotIndexedImplBase(const VariantArray&);
	size_t ApproximateHeapSize() const noexcept { return value1_.HeldHeapSize() + value2_.HeldHeapSize(); }

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const Variant& v) const {
		return (CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value1_) &
				ComparationResult::Ge) &&
			   (CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(v, value2_) & ComparationResult::Le);
	}

private:
	Variant value1_, value2_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImplBase<CondSet> {
protected:
	ComparatorNotIndexedImplBase(const VariantArray& values);
	size_t ApproximateHeapSize() const noexcept {
		size_t size = values_.approximate_heap_size();
		for (auto it = values_.cbegin(); it != values_.cend(); ++it) {
			size += it->HeldHeapSize();
		}
		return size;
	}

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const Variant& v) const { return !IsNaN(v) && values_.find(v) != values_.cend(); }

private:
	MultiHashSet<Variant, RelaxedHasher<NotComparable::Return>::indexesCount, RelaxedHasher<NotComparable::Return>,
				 ConditionComparator<NotComparable::Return>>
		values_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImplBase<CondLike> {
protected:
	ComparatorNotIndexedImplBase(const VariantArray&);
	size_t ApproximateHeapSize() const noexcept { return value_.heap_size(); }

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const Variant& v) const {
		if (!v.Type().Is<KeyValueType::String>()) {
			return false;
		}
		return matchLikePattern(static_cast<p_string>(v), valueView_);
	}

private:
	key_string value_;
	std::string_view valueView_;
};

template <CondType Cond, bool Distinct>
class ComparatorNotIndexedImpl;

template <CondType Cond>
class [[nodiscard]] ComparatorNotIndexedImpl<Cond, false> : private ComparatorNotIndexedImplBase<Cond> {
	using Base = ComparatorNotIndexedImplBase<Cond>;

public:
	ComparatorNotIndexedImpl(const VariantArray& values, const PayloadType& payloadType, const TagsPath& fieldPath)
		: Base{values}, payloadType_{payloadType}, fieldPath_{fieldPath} {}

	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		for (const Variant& v : buffer_) {
			if (Base::Compare(v)) {
				return true;
			}
		}
		return false;
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType /*rowId*/) const noexcept {}
	using Base::ConditionStr;
	using Base::ApproximateHeapSize;

private:
	PayloadType payloadType_;
	TagsPath fieldPath_;
	VariantArray buffer_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImpl<CondAny, false> {
public:
	ComparatorNotIndexedImpl(const PayloadType& payloadType, const TagsPath& fieldPath)
		: payloadType_{payloadType}, fieldPath_{fieldPath} {}

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		for (const Variant& v : buffer_) {
			if (!v.IsNullValue()) {
				return true;
			}
		}
		return false;
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType /*rowId*/) const noexcept {}

private:
	PayloadType payloadType_;
	TagsPath fieldPath_;
	VariantArray buffer_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImpl<CondAny, true> {
public:
	ComparatorNotIndexedImpl(const PayloadType& payloadType, const TagsPath& fieldPath)
		: payloadType_{payloadType}, fieldPath_{fieldPath} {}

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		for (const Variant& v : buffer_) {
			if (!v.IsNullValue() && distinct_.Compare(v)) {
				return true;
			}
		}
		return false;
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_True; }
	void ExcludeDistinctValues(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		for (Variant& v : buffer_) {
			distinct_.ExcludeValues(std::move(v));
		}
	}

private:
	ComparatorNotIndexedDistinct distinct_;
	PayloadType payloadType_;
	TagsPath fieldPath_;
	VariantArray buffer_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImpl<CondEmpty, false> {
public:
	ComparatorNotIndexedImpl(const PayloadType& payloadType, const TagsPath& fieldPath)
		: payloadType_{payloadType}, fieldPath_{fieldPath} {}

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		if (buffer_.IsObjectValue()) [[unlikely]] {
			return false;
		}
		for (const Variant& v : buffer_) {
			if (v.IsNullValue()) [[unlikely]] {
				return true;
			}
		}
		return buffer_.empty();
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType /*rowId*/) const noexcept {}

private:
	PayloadType payloadType_;
	TagsPath fieldPath_;
	VariantArray buffer_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImpl<CondDWithin, false> {
public:
	ComparatorNotIndexedImpl(const VariantArray& values, const PayloadType& payloadType, const TagsPath& fieldPath);

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		VariantArray buffer;
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer, KeyValueType::Undefined{});
		if (buffer.size() < 2 || !buffer[0].Type().IsNumeric() || !buffer[1].Type().IsNumeric()) {
			return false;
		}
		return DWithin(Point{buffer[0].As<double>(), buffer[1].As<double>()}, point_, distance_);
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType /*rowId*/) const noexcept {}

protected:
	PayloadType payloadType_;
	TagsPath fieldPath_;
	Point point_;
	double distance_;
};

template <>
class [[nodiscard]] ComparatorNotIndexedImpl<CondAllSet, false> {
public:
	ComparatorNotIndexedImpl(const VariantArray& values, const PayloadType& payloadType, const TagsPath& fieldPath);
	size_t ApproximateHeapSize() const noexcept { return values_.Values().HeldHeapSize(); }

	std::string ConditionStr() const;
	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType /*rowId*/) {
		ConstPayload{payloadType_, item}.GetByJsonPath(fieldPath_, buffer_, KeyValueType::Undefined{});
		return values_.Check(buffer_);
	}
	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType /*rowId*/) const noexcept {}

protected:
	PayloadType payloadType_;
	TagsPath fieldPath_;
	VariantArray buffer_;
	RelaxedAllSet values_;
};

using ComparatorNotIndexedVariant =
	std::variant<ComparatorNotIndexedImpl<CondAny, false>, ComparatorNotIndexedImpl<CondEmpty, false>,
				 ComparatorNotIndexedImpl<CondEq, false>, ComparatorNotIndexedImpl<CondLt, false>, ComparatorNotIndexedImpl<CondLe, false>,
				 ComparatorNotIndexedImpl<CondGt, false>, ComparatorNotIndexedImpl<CondGe, false>,
				 ComparatorNotIndexedImpl<CondRange, false>, ComparatorNotIndexedImpl<CondLike, false>,
				 ComparatorNotIndexedImpl<CondSet, false>, ComparatorNotIndexedImpl<CondAllSet, false>,
				 ComparatorNotIndexedImpl<CondDWithin, false>, ComparatorNotIndexedImpl<CondAny, true>>;

}  // namespace comparators

class [[nodiscard]] ComparatorNotIndexed {
public:
	ComparatorNotIndexed(std::string_view fieldName, CondType cond, const VariantArray& values, const PayloadType& payloadType,
						 const TagsPath& fieldPath, IsDistinct distinct)
		: impl_{createImpl(cond, values, payloadType, fieldPath, distinct)}, fieldName_{fieldName} {}

	const std::string& Name() const& noexcept { return fieldName_; }
	auto Name() const&& = delete;
	size_t ApproximateHeapSize() const {
		return approximateStringHeapSize(fieldName_) + std::visit(comparators::approximateHeapSizeOrZero, impl_);
	}
	std::string ConditionStr() const;
	std::string Dump() const { return Name() + ' ' + ConditionStr(); }
	int GetMatchedCount(bool invert) const noexcept {
		assertrx_dbg(totalCalls_ >= matchedCount_);
		return invert ? (totalCalls_ - matchedCount_) : matchedCount_;
	}
	double Cost(double expectedIterations) const noexcept {
		return comparators::kNonIdxFieldComparatorCostMultiplier * double(expectedIterations) + 1.0 +
			   (isNotOperation_ ? expectedIterations : 0.0);
	}
	void SetNotOperationFlag(bool isNotOperation) noexcept { isNotOperation_ = isNotOperation; }

	RX_ALWAYS_INLINE bool Compare(const PayloadValue& item, IdType rowId) {
		static_assert(std::variant_size_v<comparators::ComparatorNotIndexedVariant> == 13);
		bool res;
		++totalCalls_;
		switch (impl_.index()) {
			case 0:
				res = std::get_if<0>(&impl_)->Compare(item, rowId);
				break;
			case 1:
				res = std::get_if<1>(&impl_)->Compare(item, rowId);
				break;
			case 2:
				res = std::get_if<2>(&impl_)->Compare(item, rowId);
				break;
			case 3:
				res = std::get_if<3>(&impl_)->Compare(item, rowId);
				break;
			case 4:
				res = std::get_if<4>(&impl_)->Compare(item, rowId);
				break;
			case 5:
				res = std::get_if<5>(&impl_)->Compare(item, rowId);
				break;
			case 6:
				res = std::get_if<6>(&impl_)->Compare(item, rowId);
				break;
			case 7:
				res = std::get_if<7>(&impl_)->Compare(item, rowId);
				break;
			case 8:
				res = std::get_if<8>(&impl_)->Compare(item, rowId);
				break;
			case 9:
				res = std::get_if<9>(&impl_)->Compare(item, rowId);
				break;
			case 10:
				res = std::get_if<10>(&impl_)->Compare(item, rowId);
				break;
			case 11:
				res = std::get_if<11>(&impl_)->Compare(item, rowId);
				break;
			case 12:
				res = std::get_if<12>(&impl_)->Compare(item, rowId);
				break;
			default:
				abort();
		}
		matchedCount_ += res;
		return res;
	}
	void ExcludeDistinctValues(const PayloadValue& item, IdType rowId) {
		static_assert(std::variant_size_v<comparators::ComparatorNotIndexedVariant> == 13);
		switch (impl_.index()) {
			case 0:
				return std::get_if<0>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 1:
				return std::get_if<1>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 2:
				return std::get_if<2>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 3:
				return std::get_if<3>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 4:
				return std::get_if<4>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 5:
				return std::get_if<5>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 6:
				return std::get_if<6>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 7:
				return std::get_if<7>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 8:
				return std::get_if<8>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 9:
				return std::get_if<9>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 10:
				return std::get_if<10>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 11:
				return std::get_if<11>(&impl_)->ExcludeDistinctValues(item, rowId);
			case 12:
				return std::get_if<12>(&impl_)->ExcludeDistinctValues(item, rowId);
			default:
				abort();
		}
	}
	reindexer::IsDistinct IsDistinct() const {
		return std::visit([](auto& impl) { return impl.IsDistinct(); }, impl_);
	}
	bool IsIndexed() const noexcept { return false; }

private:
	using ImplVariantType = comparators::ComparatorNotIndexedVariant;
	static ImplVariantType createImpl(CondType, const VariantArray& values, const PayloadType&, const TagsPath&, reindexer::IsDistinct);

	int totalCalls_{0};
	int matchedCount_{0};
	ImplVariantType impl_;
	std::string fieldName_;
	bool isNotOperation_{false};
};

}  // namespace reindexer
