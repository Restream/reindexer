#include "tagspath.h"
#include "core/cjson/tagsmatcher.h"

namespace reindexer {

bool Compare(TagsPathWithSubscriptsView lhs, const TagsPath& rhs) noexcept {
	const size_t ourSize = lhs.size();
	const size_t otherSize = rhs.size();
	if (otherSize > ourSize) {
		return false;
	}
	size_t i = 0;
	for (; i < otherSize; ++i) {
		if (lhs[i] != rhs[i]) {
			return false;
		}
	}
	for (; i < ourSize; ++i) {
		if (!lhs[i].IsTagIndex()) {
			return false;
		}
	}
	return true;
}

void Dump(auto& os, const TagsPath& path, const TagsMatcher* tm) {
	for (size_t i = 0; i < path.size(); ++i) {
		if (i != 0) {
			os << '.';
		}
		if (tm) {
			os << tm->tag2name(path[i]);
		}
		os << '<' << path[i].AsNumber() << '>';
	}
}
template void Dump(std::ostream&, const TagsPath&, const TagsMatcher*);

template <unsigned hvSize>
void TagsPathWithSubscriptsImpl<hvSize>::Dump(auto& os, TagsMatcher* tm) const {
	using namespace std::string_view_literals;
	for (size_t i = 0; i < this->size(); ++i) {
		const auto& node = (*this)[i];
		if (node.IsTagName()) {
			const auto name = node.GetTagName();
			if (i != 0) {
				os << '.';
			}
			if (tm) {
				os << tm->tag2name(name);
			}
			os << '<' << name.AsNumber() << '>';
		} else {
			const auto index = node.GetTagIndex();
			if (index.IsAll()) {
				os << "[*]"sv;
			} else {
				os << '[' << index.AsNumber() << ']';
			}
		}
	}
}

template void TagsPathWithSubscriptsImpl<6>::Dump(std::ostream&, TagsMatcher*) const;
template void TagsPathWithSubscriptsImpl<16>::Dump(std::ostream&, TagsMatcher*) const;

}  // namespace reindexer
