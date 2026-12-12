#pragma once

#include <memory>

#include "core/payload/fieldsset.h"
#include "estl/concepts.h"

namespace reindexer {

class FieldsNamesFilter;
class NamespaceMetadataView;
class PayloadType;
class [[nodiscard]] FieldsFilter {
public:
	FieldsFilter() noexcept = default;
	FieldsFilter(const FieldsNamesFilter&, const NamespaceMetadataView&);
	template <concepts::ConvertibleToString Str>
	FieldsFilter(const Str& field, const NamespaceMetadataView&);
	FieldsFilter(std::span<const std::string> fields, const NamespaceMetadataView&);

	template <unsigned hvSize>
	bool Match(const TagsPathWithSubscriptsImpl<hvSize>& tagsPath) const noexcept {
		return allRegularFields_ || regularFields_.Match(tagsPath);
	}
	bool HasTagsPaths() const noexcept {
		return (!allRegularFields_ && !regularFields_.Paths().empty()) || (!allVectorFields_ && !vectorFields_.Paths().empty());
	}
	bool HasStars() const noexcept { return allRegularFields_ || allVectorFields_; }
	bool HasVectors() const noexcept { return allVectorFields_ || !vectorFields_.Empty(); }

	bool ContainsVector(int idx) const noexcept { return allVectorFields_ || vectorFields_.Contains(idx); }
	template <unsigned hvSize>
	bool ContainsVector(const TagsPathWithSubscriptsImpl<hvSize>& tagsPath) const noexcept {
		return allVectorFields_ || (!vectorFields_.Empty() && vectorFields_.Match(tagsPath));
	}

	const FieldsSetWithSubscripts& RegularFields() const& noexcept {
		assertrx_dbg(!allRegularFields_);
		return regularFields_;
	}
	const FieldsSetWithSubscripts* TryRegularFields() const& noexcept { return allRegularFields_ ? nullptr : &regularFields_; }
	const FieldsSetWithSubscripts& VectorFields() const& noexcept {
		assertrx_dbg(!allVectorFields_);
		return vectorFields_;
	}
	const FieldsSetWithSubscripts* TryVectorFields() const& noexcept { return allVectorFields_ ? nullptr : &vectorFields_; }

	static const FieldsFilter& AllFields();
	static std::shared_ptr<const FieldsFilter> AllFieldsPtr();
	static std::shared_ptr<const FieldsFilter> Create(const FieldsNamesFilter&, const NamespaceMetadataView&);
	static FieldsFilter FromFieldsSet(const FieldsSet&, const PayloadType&, const NamespaceMetadataView&);
	static const FieldsFilter& Empty() noexcept;
	static const std::shared_ptr<const FieldsFilter>& EmptyPtr() noexcept;

	template <typename P>
		requires concepts::OneOf<std::remove_cvref_t<P>, TagsPath, TagsPathView, TagsPathWithSubscripts>
	static FieldsFilter FromPath(P&& path) {
		FieldsFilter result{false, false};
		result.regularFields_.PushBack(TagsPathWithSubscripts{std::forward<P>(path)});
		return result;
	}
	template <typename P>
		requires concepts::OneOf<std::remove_cvref_t<P>, TagsPath, TagsPathWithSubscripts>
	static FieldsFilter FromVectorPath(P&& path) {
		FieldsFilter result{false, false};
		result.vectorFields_.PushBack(TagsPathWithSubscripts{std::forward<P>(path)});
		return result;
	}

	auto RegularFields() const&& = delete;
	auto TryRegularFields() const&& = delete;
	auto VectorFields() const&& = delete;
	auto TryVectorFields() const&& = delete;

	std::string Dump() const;

private:
	FieldsFilter(bool allReg, bool allVec) noexcept : allRegularFields_{allReg}, allVectorFields_{allVec} {}

	template <concepts::ConvertibleToString Str>
	void add(const Str& field, const NamespaceMetadataView&);

	void fill(std::span<const std::string> fields, const NamespaceMetadataView&);

	FieldsSetWithSubscripts regularFields_;
	FieldsSetWithSubscripts vectorFields_;
	bool allRegularFields_{true};
	bool allVectorFields_{false};
};

}  // namespace reindexer
