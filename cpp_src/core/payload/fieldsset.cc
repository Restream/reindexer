#include "fieldsset.h"
#include <sstream>
#include "core/enums.h"

namespace reindexer {

[[noreturn]] void IndexesFieldsSet::throwMaxValueError(int f) {
	throw Error(errLogic, "Can not push_back({}) to IndexesFieldsSet. Value must be in scope [-1,{}]", f, kMaxIndexes - 1);
}

template <concepts::OneOf<TagsPath, TagsPathWithSubscripts> Path>
std::string FieldsSetImpl<Path>::ToString(DumpWithMask withMask) const {
	std::stringstream ret;
	Dump(ret, withMask);
	return ret.str();
}

template <concepts::OneOf<TagsPath, TagsPathWithSubscripts> Path>
void FieldsSetImpl<Path>::throwMaxValueError(int f) {
	throw Error(errLogic, "Can not PushBack({}) to FieldsSet. Value must be in scope [-1,{}]", f, kMaxIndexes - 1);
}

template <concepts::OneOf<TagsPath, TagsPathWithSubscripts> Path>
void FieldsSetImpl<Path>::throwMaxPathsError() {
	throw Error(errLogic, "FieldsSet can reference at most {} JSON paths", kMaxPaths);
}

template <concepts::OneOf<TagsPath, TagsPathWithSubscripts> Path>
void FieldsSetImpl<Path>::Dump(std::ostream& os, DumpWithMask withMask) const {
	os << "{[";
	for (auto b = fieldCodes_.cbegin(), it = b, e = fieldCodes_.cend(); it != e; ++it) {
		if (it != b) {
			os << ", ";
		}
		os << (isPath(*it) ? static_cast<int>(IndexValueType::SetByJsonPath) : *it);
	}
	os << "], ";
	if (withMask == DumpWithMask_True) {
		os << "mask: " << mask_ << ", ";
	}
	os << "tagsPaths: [";
	for (auto b = tagsPaths_.cbegin(), it = b, e = tagsPaths_.cend(); it != e; ++it) {
		if (it != b) {
			os << ", ";
		}
		os << '[';
		for (bool first = true; const auto& node : *it) {
			if (!std::exchange(first, false)) {
				os << ", ";
			}
			if constexpr (std::is_same_v<Path, TagsPath>) {
				os << node.AsNumber();
			} else if (node.IsTagName()) {
				os << node.GetTagName().AsNumber();
			} else {
				os << '?';
			}
		}
		os << ']';
	}
	os << "]}";
}

template class FieldsSetImpl<TagsPath>;
template class FieldsSetImpl<TagsPathWithSubscripts>;

}  // namespace reindexer
