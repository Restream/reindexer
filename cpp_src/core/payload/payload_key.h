#pragma once

#include "core/payload/payloadiface.h"

namespace reindexer::payload_key {

template <typename HashPathValues>
size_t Hash(const ConstPayload& payload, const FieldsSet& fields, HashPathValues hashPathValues) {
	uint64_t hash = 0;
	VariantArray values;
	for (const auto field : fields) {
		hash *= VariantArray::kHashMagic;
		if (const auto* path = field.TryPath()) {
			payload.GetByJsonPath(*path, values, KeyValueType::Undefined{});
			hash ^= hashPathValues(values);
		} else {
			const int index = field.GetIndex();
			const auto& f = payload.Type().Field(index);
			if (f.IsArray()) {
				const auto arr = payload_access::readArrayMeta(payload.Ptr(), f.Offset());
				hash ^= arr.len;
				auto* p = payload.Value()->Ptr() + arr.offset;
				for (int i = 0; i < arr.len; ++i, p += f.ElemSizeof()) {
					hash ^= PayloadFieldValue(f, p).Hash();
				}
			} else {
				assertrx_dbg(!f.Type().Is<KeyValueType::FloatVector>());
				hash ^= payload.Field(index).Hash();
			}
		}
	}
	return hash;
}

template <typename EqualPathValues>
bool Equal(const ConstPayload& lhs, const ConstPayload& rhs, const FieldsSet& fields, EqualPathValues equalPathValues) {
	VariantArray leftValues, rightValues;
	for (const auto field : fields) {
		if (const auto* path = field.TryPath()) {
			lhs.GetByJsonPath(*path, leftValues, KeyValueType::Undefined{});
			rhs.GetByJsonPath(*path, rightValues, KeyValueType::Undefined{});
			if (!equalPathValues(leftValues, rightValues)) {
				return false;
			}
		} else {
			const int index = field.GetIndex();
			const auto& f = lhs.Type().Field(index);
			if (f.IsArray()) {
				const auto left = payload_access::readArrayMeta(lhs.Ptr(), f.Offset());
				const auto right = payload_access::readArrayMeta(rhs.Ptr(), f.Offset());
				if (left.len != right.len) {
					return false;
				}
				auto* lp = lhs.Value()->Ptr() + left.offset;
				auto* rp = rhs.Value()->Ptr() + right.offset;
				for (int i = 0; i < left.len; ++i, lp += f.ElemSizeof(), rp += f.ElemSizeof()) {
					if (!PayloadFieldValue(f, lp).IsEQ(PayloadFieldValue(f, rp))) {
						return false;
					}
				}
			} else if (!lhs.Field(index).IsEQ(rhs.Field(index))) {
				return false;
			}
		}
	}
	return true;
}

}  // namespace reindexer::payload_key
