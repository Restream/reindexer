#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include "core/cjson/tagspath.h"
#include "core/key_value_type.h"
#include "core/payload/fieldsset.h"

namespace reindexer {

class Index;
class PayloadType;
class TagsMatcher;
struct CollateOpts;
namespace ns_indexes {
class Registry;
}

/**
 * @brief Borrows the namespace field metadata without exposing index mutation or namespace operations.
 * @pre The namespace must outlive the view. The caller must hold the namespace lock while using the view and
 * references obtained from it; those references must not be retained across changes to the field layout.
 */
class [[nodiscard]] NamespaceMetadataView {
public:
	/** @brief Index properties borrowed from the same locked namespace as the metadata view. */
	class [[nodiscard]] IndexMetadata {
	public:
		const std::string& Name() const& noexcept { return name_; }
		const FieldsSet& Fields() const& noexcept { return fields_; }
		IndexType Type() const noexcept { return type_; }
		KeyValueType KeyType() const noexcept { return keyType_; }
		KeyValueType SelectKeyType() const noexcept { return selectKeyType_; }

		auto Name() const&& = delete;
		auto Fields() const&& = delete;

	private:
		friend class NamespaceMetadataView;

		explicit IndexMetadata(const Index&) noexcept;

		const std::string& name_;
		const FieldsSet& fields_;
		IndexType type_;
		KeyValueType keyType_;
		KeyValueType selectKeyType_;
	};

	/** @brief Half-open range of composite index positions. */
	struct [[nodiscard]] CompositeIndexesRange {
		int begin;
		int end;
	};

	/**
	 * @brief Looks up a case-insensitive index name or '#pk', without a JSON-path fallback.
	 * @return the index position, or std::nullopt if the name is unknown.
	 */
	std::optional<int> TryGetIndexPosByName(std::string_view name) const noexcept;
	/**
	 * @brief Looks up a case-insensitive index name or '#pk', then falls back to a JSON-path lookup.
	 * The JSON-path lookup excludes indexes with multiple paths.
	 * @return the index position, or std::nullopt if neither lookup matches.
	 */
	std::optional<int> TryGetIndexPosByNameOrJsonPath(std::string_view name) const;
	/**
	 * @brief Looks up a regular or sparse index by JSON-path, excluding indexes with multiple JSON-paths.
	 * Index names and the '#pk' alias are not resolved.
	 * @return the index position, or std::nullopt if no path matches.
	 */
	std::optional<int> TryGetIndexPosByJsonPath(std::string_view jsonPath) const noexcept;
	/** @brief Reports whether the index at pos is a float vector index. @pre pos is a valid index position. */
	bool IsFloatVectorIndex(int pos) const noexcept;
	/** @brief Reports whether the index at pos is a fulltext index. @pre pos is a valid index position. */
	bool IsFulltextIndex(int pos) const noexcept;
	/** @brief Reports whether the index at pos is sparse. @pre pos is a valid index position. */
	bool IsSparseIndex(int pos) const noexcept;
	/** @brief Reports whether the index at pos stores arrays. @pre pos is a valid index position. */
	bool IsArrayIndex(int pos) const noexcept;
	/** @brief Returns the number of indexes in the current field layout. */
	int IndexesCount() const noexcept;
	/** @brief Borrows the properties of the index at pos. @pre pos is a valid index position. */
	IndexMetadata GetIndexMetadata(int pos) const& noexcept;
	/** @brief Returns the positions occupied by composite indexes in the current field layout. */
	CompositeIndexesRange GetCompositeIndexesRange() const noexcept;
	/** @brief Borrows the positions of composite indexes containing this field. */
	std::span<const int> GetCompositeIndexesForField(int field) const& noexcept;
	/** @brief Returns the fields of the index at pos. @pre pos is a valid index position. */
	const FieldsSet& GetIndexFields(int pos) const& noexcept;
	/** @brief Borrows the index's string comparison rules. @pre pos is a valid index position. */
	const CollateOpts& GetIndexCollateOpts(int pos) const& noexcept;
	/** @brief Borrows the index column, or returns nullptr if unavailable. @pre pos is a valid index position. */
	const void* GetIndexColumnData(int pos) const& noexcept;
	/** @brief Returns the current payload layout. */
	const PayloadType& GetPayloadType() const& noexcept;
	/** @brief Borrows the current JSON-path tag mapping. */
	const TagsMatcher& GetTagsMatcher() const& noexcept;
	/** @brief Resolves a JSON-path using existing tags only; returns an empty path if a tag is unknown. */
	TagsPath GetTagsPath(std::string_view jsonPath) const;

	auto GetIndexMetadata(int pos) const&& = delete;
	auto GetCompositeIndexesForField(int field) const&& = delete;
	auto GetIndexFields(int pos) const&& = delete;
	auto GetIndexCollateOpts(int pos) const&& = delete;
	auto GetIndexColumnData(int pos) const&& = delete;
	auto GetPayloadType() const&& = delete;
	auto GetTagsMatcher() const&& = delete;

private:
	friend class NamespaceImpl;

	explicit NamespaceMetadataView(const ns_indexes::Registry& registry) noexcept : registry_{&registry} {}

	const ns_indexes::Registry* registry_;
};

}  // namespace reindexer
