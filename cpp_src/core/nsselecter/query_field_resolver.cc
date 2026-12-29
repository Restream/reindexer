#include "query_field_resolver.h"

#include "core/type_consts_helpers.h"

namespace reindexer {

void QueryFieldResolver::BindIndex(QueryField& qField, int idxNo) const {
	const auto idx = metadata_.GetIndexMetadata(idxNo);
	auto types = idxNo >= metadata_.GetCompositeIndexesRange().begin ? GetCompositeFieldTypes(idx) : QueryField::CompositeTypesVecT{};
	qField.SetIndexData(idxNo, idx.Name(), FieldsSet(idx.Fields()), idx.KeyType(), idx.SelectKeyType(),
						IsArray(metadata_.IsArrayIndex(idxNo)), std::move(types));
}

QueryField::CompositeTypesVecT QueryFieldResolver::GetCompositeFieldTypes(const NamespaceMetadataView::IndexMetadata& idx) const {
	const auto& fields = idx.Fields();
	QueryField::CompositeTypesVecT types;
	types.reserve(fields.Size());
	for (const auto field : fields) {
		if (const auto* fieldIdx = field.TryIndex()) [[likely]] {
			assertrx_throw(*fieldIdx <= metadata_.GetCompositeIndexesRange().begin);
			types.emplace_back(metadata_.GetIndexMetadata(*fieldIdx).SelectKeyType());
		} else {
			// Only full-text composite indexes can contain non-indexed JSON paths.
			assertrx_throw(IsFullText(idx.Type()));
			types.emplace_back(KeyValueType::String{});
		}
	}
	return types;
}

void QueryFieldResolver::Resolve(QueryField& qField) const {
	if (const auto idxNo = metadata_.TryGetIndexPosByNameOrJsonPath(qField.FieldName())) {
		BindIndex(qField, *idxNo);
	} else {
		FieldsSet fields;
		fields.PushBack(metadata_.GetTagsPath(qField.FieldName()));
		qField.SetField(std::move(fields));
	}
}

void QueryFieldResolver::VerifyFloatVectorCondition(int idxNo, CondType cond) const {
	if (metadata_.IsFloatVectorIndex(idxNo) && cond != CondKnn && cond != CondAny && cond != CondEmpty) {
		const auto index = metadata_.GetIndexMetadata(idxNo);
		throw Error{errParams, "Valid conditions for float vector index are KNN, Empty, Any; attempt to use '{}' on field '{}'",
					CondTypeToStrShort(cond), index.Name()};
	}
}

void QueryFieldResolver::VerifyJoinField(const QueryField& qField, StrictMode strictMode) const {
	if (qField.IsFieldIndexed()) {
		if (metadata_.IsFloatVectorIndex(qField.IndexNo())) [[unlikely]] {
			throw Error(errParams, "Float vector indexes are not allowed in ON statement: {}", qField.FieldName());
		}
		if (metadata_.IsFulltextIndex(qField.IndexNo())) [[unlikely]] {
			throw Error(errParams, "Fulltext indexes are not allowed in ON statement: {}", qField.FieldName());
		}
		return;
	}
	if (strictMode == StrictModeIndexes) [[unlikely]] {
		throw Error(errStrictMode, "Current query strict mode allows using only indexed fields in ON statement: {}", qField.FieldName());
	} else if (strictMode == StrictModeNames) {
		if (metadata_.GetTagsPath(qField.FieldName()).empty()) [[unlikely]] {
			throw Error(errStrictMode, "Current query strict mode allows using only existing fields in ON statement: {}",
						qField.FieldName());
		}
	}
}

}  // namespace reindexer
