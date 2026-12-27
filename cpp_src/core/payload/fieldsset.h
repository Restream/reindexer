#pragma once

#include <algorithm>
#include <bitset>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <iterator>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include "core/cjson/tagspath.h"
#include "core/enums.h"
#include "core/type_consts.h"
#include "estl/concepts.h"
#include "estl/h_vector.h"
#include "tools/assertrx.h"

namespace reindexer {

static_assert(sizeof(std::bitset<kMaxIndexes>) == 32, "Expecting no overhead from std::bitset");

using ScalarIndexesSetT = std::bitset<kMaxIndexes>;

class [[nodiscard]] IndexesFieldsSet {
public:
	IndexesFieldsSet() noexcept = default;
	IndexesFieldsSet(int f) { push_back(f); }
	bool contains(int f) const noexcept { return f >= 0 && f < kMaxIndexes && mask_.test(unsigned(f)); }
	void push_back(int f) {
		if (f < 0) {
			return;
		}
		if (f >= kMaxIndexes) {
			throwMaxValueError(f);
		}
		mask_.set(unsigned(f));
	}
	const std::bitset<kMaxIndexes>& mask() const& noexcept { return mask_; }
	const std::bitset<kMaxIndexes>& mask() const&& = delete;
	unsigned count() const noexcept { return mask_.count(); }

private:
	[[noreturn]] void throwMaxValueError(int f);
	std::bitset<kMaxIndexes> mask_;
};

template <concepts::OneOf<TagsPath, TagsPathWithSubscripts> Path>
class [[nodiscard]] FieldsSetImpl {
	static_assert(std::numeric_limits<int16_t>::max() >= kMaxIndexes, "Must be able to store any indexed field number");
	static_assert(std::numeric_limits<int16_t>::min() <= IndexValueType::SetByJsonPath, "Must be able to store path references");
	static constexpr size_t kMaxPaths = IndexValueType::SetByJsonPath - std::numeric_limits<int16_t>::min() + 1;

public:
	auto Size() const noexcept { return fieldCodes_.size(); }
	bool Empty() const noexcept { return fieldCodes_.empty(); }

	// Index pointers refer to this Field; path pointers refer to the owning FieldsSetImpl.
	class [[nodiscard]] Field {
	public:
		enum class [[nodiscard]] Kind { Index, JsonPath };

		Field() noexcept = default;
		Field(int index) noexcept : value_(index) {}
		Field(const Path* path) noexcept : value_(path) {}

		Kind Type() const noexcept { return std::holds_alternative<int>(value_) ? Kind::Index : Kind::JsonPath; }
		const int* TryIndex() const& noexcept { return std::get_if<int>(&value_); }
		const int* TryIndex() const&& = delete;
		const Path* TryPath() const noexcept {
			const auto* path = std::get_if<const Path*>(&value_);
			return path ? *path : nullptr;
		}
		int GetIndex() const { return std::get<int>(value_); }
		const Path& GetPath() const { return *std::get<const Path*>(value_); }

	private:
		std::variant<int, const Path*> value_;
	};

private:
	class [[nodiscard]] Iterator {
	public:
		using value_type = Field;
		using difference_type = std::ptrdiff_t;
		using iterator_concept = std::forward_iterator_tag;

		Iterator() noexcept = default;
		value_type operator*() const { return (*fields_)[fieldPos_]; }
		Iterator& operator++() noexcept {
			++fieldPos_;
			return *this;
		}
		Iterator operator++(int) noexcept {
			const auto previous = *this;
			++*this;
			return previous;
		}
		bool operator==(const Iterator& other) const noexcept = default;

	private:
		friend class FieldsSetImpl;
		Iterator(const FieldsSetImpl& fields, size_t fieldPos) noexcept : fields_(&fields), fieldPos_(fieldPos) {}

		const FieldsSetImpl* fields_{nullptr};
		size_t fieldPos_{0};
	};

public:
	using iterator = Iterator;

	iterator begin() const& noexcept { return iterator{*this, 0}; }
	iterator end() const& noexcept { return iterator{*this, Size()}; }
	iterator begin() const&& = delete;
	iterator end() const&& = delete;
	Field operator[](size_t fieldPos) const& {
		const auto field = fieldCodes_[fieldPos];
		if (isPath(field)) {
			const auto pathPos = decodePath(field);
			assertrx_throw(pathPos < tagsPaths_.size());
			return &tagsPaths_[pathPos];
		}
		return static_cast<int>(field);
	}
	Field operator[](size_t) const&& = delete;

	FieldsSetImpl(int f) { PushBack(f); }
	FieldsSetImpl(std::initializer_list<int> l) {
		for (auto f : l) {
			PushBack(f);
		}
	}
	FieldsSetImpl() = default;
	FieldsSetImpl(const FieldsSetImpl&) = default;
	FieldsSetImpl(FieldsSetImpl&&) noexcept = default;
	FieldsSetImpl& operator=(const FieldsSetImpl&) = default;
	FieldsSetImpl& operator=(FieldsSetImpl&&) noexcept = default;

	template <typename P>
		requires std::same_as<std::remove_cvref_t<P>, Path>
	void PushBack(P&& fieldPath) {
		if (!Contains(fieldPath)) {
			if (tagsPaths_.size() >= kMaxPaths) [[unlikely]] {
				throwMaxPathsError();
			}
			fieldCodes_.push_back(encodePath(tagsPaths_.size()));
			tagsPaths_.emplace_back(std::forward<P>(fieldPath));
		}
	}
	template <typename P>
		requires std::same_as<std::remove_cvref_t<P>, Path>
	void PushFront(P&& fieldPath) {
		if (!Contains(fieldPath)) {
			if (tagsPaths_.size() >= kMaxPaths) [[unlikely]] {
				throwMaxPathsError();
			}
			const auto inserted = fieldCodes_.insert(fieldCodes_.cbegin(), encodePath(0));
			tagsPaths_.insert(tagsPaths_.cbegin(), Path(std::forward<P>(fieldPath)));
			for (auto it = inserted + 1, end = fieldCodes_.end(); it != end; ++it) {
				if (isPath(*it)) {
					--*it;
				}
			}
		}
	}

	void PushBack(int f) {
		if (f < 0) {
			return;
		}
		if (f >= kMaxIndexes) {
			throwMaxValueError(f);
		}
		if (!Contains(f)) {
			fieldCodes_.push_back(f);
			mask_.set(unsigned(f));
		}
	}
	void PushBack(Field field) {
		if (const auto* index = field.TryIndex()) {
			PushBack(*index);
		} else {
			PushBack(field.GetPath());
		}
	}
	void PushFront(int f) {
		if (f < 0) {
			return;
		}
		if (f >= kMaxIndexes) {
			throwMaxValueError(f);
		}
		if (!Contains(f)) {
			fieldCodes_.insert(fieldCodes_.cbegin(), f);
			mask_.set(unsigned(f));
		}
	}

	void Erase(int f) {
		if (f == IndexValueType::SetByJsonPath) {
			eraseFirstPath();
		} else if (Contains(f)) {
			const auto it = std::find(fieldCodes_.cbegin(), fieldCodes_.cend(), f);
			assertrx(it != fieldCodes_.cend());
			fieldCodes_.erase(it);
			mask_.reset(unsigned(f));
		}
	}

	bool Contains(int f) const noexcept { return f >= 0 && f < kMaxIndexes && mask_.test(unsigned(f)); }
	bool Contains(const Path& path) const noexcept {
		return std::any_of(tagsPaths_.cbegin(), tagsPaths_.cend(), [&](const Path& storedPath) { return equalPaths(storedPath, path); });
	}
	// Checks inclusion of indexed field numbers only; paths in either set are ignored.
	bool ContainsAllIndexFields(const FieldsSetImpl& f) const noexcept { return (mask_ & f.mask_) == f.mask_; }
	bool ContainsAllIndexFields(const IndexesFieldsSet& f) const noexcept { return (mask_ & f.mask()) == f.mask(); }
	template <typename P>
	bool Match(const P& tagsPath) const noexcept {
		return tagsPaths_.empty() ||
			   std::any_of(tagsPaths_.cbegin(), tagsPaths_.cend(), [&](const Path& path) { return comparePaths(tagsPath, path); });
	}
	void Clear() noexcept {
		fieldCodes_.clear();
		tagsPaths_.clear();
		mask_.reset();
	}

	std::span<const Path> Paths() const& noexcept { return tagsPaths_; }
	auto Paths() const&& = delete;

	bool operator==(const FieldsSetImpl& f) const noexcept {
		return mask_ == f.mask_ && fieldCodes_ == f.fieldCodes_ && tagsPaths_.size() == f.tagsPaths_.size() &&
			   std::equal(tagsPaths_.cbegin(), tagsPaths_.cend(), f.tagsPaths_.cbegin(),
						  [](const Path& lhs, const Path& rhs) { return equalPaths(lhs, rhs); });
	}
	bool operator!=(const FieldsSetImpl& f) const noexcept { return !(*this == f); }

	void Dump(std::ostream& os, DumpWithMask withMask) const;
	std::string ToString(DumpWithMask withMask) const;

private:
	static constexpr bool isPath(int16_t field) noexcept { return field <= IndexValueType::SetByJsonPath; }
	static constexpr int16_t encodePath(size_t pos) noexcept {
		return static_cast<int16_t>(IndexValueType::SetByJsonPath - static_cast<int>(pos));
	}
	static constexpr size_t decodePath(int16_t field) noexcept { return IndexValueType::SetByJsonPath - field; }

	static bool equalPaths(const TagsPath& lhs, const TagsPath& rhs) noexcept { return lhs == rhs; }
	static bool equalPaths(const TagsPathWithSubscripts& lhs, const TagsPathWithSubscripts& rhs) noexcept {
		return Compare<IgnoreAllOmittedIndexes>(lhs, rhs);
	}

	void eraseFirstPath() {
		const auto it = std::find_if(fieldCodes_.cbegin(), fieldCodes_.cend(), isPath);
		if (it == fieldCodes_.cend()) {
			return;
		}
		const auto removed = *it;
		tagsPaths_.erase(tagsPaths_.cbegin() + decodePath(removed));
		fieldCodes_.erase(it);
		for (auto& field : fieldCodes_) {
			if (field < removed) {
				++field;
			}
		}
	}
	static bool comparePaths(const TagsPath& lhs, const TagsPath& rhs) noexcept {
		size_t i = 0, count = std::min(lhs.size(), rhs.size());
		for (; i < count && lhs[i] == rhs[i]; ++i) {
		}
		return (i == count);
	}
	template <unsigned hvSize>
	static bool comparePaths(const TagsPathWithSubscriptsImpl<hvSize>& lhs, const TagsPath& rhs) noexcept {
		for (size_t li = 0, ri = 0, ls = lhs.size(), rs = rhs.size(); li < ls && ri < rs; ++li) {
			if (lhs[li].IsTagName()) {
				if (lhs[li].GetTagName() != rhs[ri]) {
					return false;
				}
				++ri;
			}
		}
		return true;
	}
	template <unsigned hvSize>
	static bool comparePaths(const TagsPath& lhs, const TagsPathWithSubscriptsImpl<hvSize>& rhs) noexcept {
		return comparePaths(rhs, lhs);
	}
	template <unsigned lHvSize, unsigned rHvSize>
	static bool comparePaths(const TagsPathWithSubscriptsImpl<lHvSize>& lhs, const TagsPathWithSubscriptsImpl<rHvSize>& rhs) noexcept {
		return lhs.ComparePrefix(rhs);
	}
	[[noreturn]] void throwMaxValueError(int f);
	[[noreturn]] static void throwMaxPathsError();

	// Codes preserve the field order: non-negative values are indexed field numbers.
	// Path tagsPaths_[i] is encoded as SetByJsonPath - i (-2, -3, ...).
	// NotSet (-1) is never stored here.
	h_vector<int16_t, 6> fieldCodes_;
	std::bitset<kMaxIndexes> mask_;
	h_vector<Path, 1> tagsPaths_;
};

using FieldsSet = FieldsSetImpl<TagsPath>;
using FieldsSetWithSubscripts = FieldsSetImpl<TagsPathWithSubscripts>;

}  // namespace reindexer
