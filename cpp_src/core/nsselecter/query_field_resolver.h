#pragma once

#include "core/namespace/namespace_metadata_view.h"
#include "core/query/queryentry.h"

namespace reindexer {

/** @brief Resolves query fields and validates field conditions using the locked namespace metadata. */
class [[nodiscard]] QueryFieldResolver {
public:
	explicit QueryFieldResolver(NamespaceMetadataView metadata) noexcept : metadata_{metadata} {}

	/** @brief Resolves an index name or '#pk' before trying the field's JSON-path. */
	void Resolve(QueryField&) const;
	/** @brief Binds an already resolved index position. @pre pos is a valid index position. */
	void BindIndex(QueryField&, int pos) const;
	/** @brief Returns the select key types in field order for a composite index of this namespace. */
	QueryField::CompositeTypesVecT GetCompositeFieldTypes(const NamespaceMetadataView::IndexMetadata&) const;
	/** @brief Checks whether a WHERE condition is allowed on a float vector index. @pre idxNo is a valid index position. */
	void VerifyFloatVectorCondition(int idxNo, CondType cond) const;
	/** @brief Checks index kind and strict-mode restrictions for a resolved JOIN ON field. */
	void VerifyJoinField(const QueryField&, StrictMode strictMode) const;

private:
	NamespaceMetadataView metadata_;
};

}  // namespace reindexer
