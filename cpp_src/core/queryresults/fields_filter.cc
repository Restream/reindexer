#include "fields_filter.h"
#include <sstream>
#include "core/namespace/namespace_metadata_view.h"
#include "core/payload/payloadfieldtype.h"
#include "core/payload/payloadtype.h"
#include "core/query/fields_names_filter.h"

namespace reindexer {

const FieldsFilter& FieldsFilter::AllFields() {
	static const FieldsFilter filter{true, true};
	return filter;
}

std::shared_ptr<const FieldsFilter> FieldsFilter::AllFieldsPtr() {
	return std::shared_ptr<const FieldsFilter>{std::shared_ptr<const FieldsFilter>{}, &AllFields()};
}

const FieldsFilter& FieldsFilter::Empty() noexcept {
	static const FieldsFilter filter;
	return filter;
}

const std::shared_ptr<const FieldsFilter>& FieldsFilter::EmptyPtr() noexcept {
	static const std::shared_ptr<const FieldsFilter> empty{std::shared_ptr<const FieldsFilter>{}, &FieldsFilter::Empty()};
	return empty;
}

std::shared_ptr<const FieldsFilter> FieldsFilter::Create(const FieldsNamesFilter& filter, const NamespaceMetadataView& metadata) {
	if (filter.OnlyAllRegularFields()) {
		return EmptyPtr();
	} else if (filter.AllRegularFields() && filter.AllVectorFields()) {
		return AllFieldsPtr();
	} else {
		return std::make_shared<FieldsFilter>(filter, metadata);
	}
}

FieldsFilter::FieldsFilter(const FieldsNamesFilter& filter, const NamespaceMetadataView& metadata)
	: FieldsFilter{filter.AllRegularFields(), filter.AllVectorFields()} {
	if (!filter.AllRegularFields() || !filter.AllVectorFields()) {
		fill(filter.Fields(), metadata);
	}
}

template <concepts::ConvertibleToString Str>
FieldsFilter::FieldsFilter(const Str& field, const NamespaceMetadataView& metadata) : FieldsFilter{false, false} {
	add(field, metadata);
}
template FieldsFilter::FieldsFilter(const std::string_view&, const NamespaceMetadataView&);

FieldsFilter::FieldsFilter(std::span<const std::string> fields, const NamespaceMetadataView& metadata) : FieldsFilter{false, false} {
	fill(fields, metadata);
}

FieldsFilter FieldsFilter::FromFieldsSet(const FieldsSet& fields, const PayloadType& pt, const NamespaceMetadataView& metadata) {
	FieldsFilter result{false, false};
	bool hasPath = !fields.Paths().empty();
	for (const auto field : fields) {
		if (const auto* fieldIdx = field.TryIndex(); fieldIdx && *fieldIdx < pt.NumFields()) {
			const auto& paths = pt.Field(*fieldIdx).JsonPaths();
			hasPath |= !paths.empty();
			result.fill(paths, metadata);
		}
	}
	for (const auto& path : fields.Paths()) {
		result.regularFields_.PushBack(TagsPathWithSubscripts{path});
	}
	assertrx_throw(hasPath);
	return result;
}

template <concepts::ConvertibleToString Str>
void FieldsFilter::add(const Str& field, const NamespaceMetadataView& metadata) {
	if (const auto indexPos = metadata.TryGetIndexPosByJsonPath(field)) {
		const int idx = *indexPos;
		if (metadata.IsFloatVectorIndex(idx)) {
			if (!allVectorFields_) {
				vectorFields_.PushBack(idx);
				const auto& jsonPaths = metadata.GetPayloadType().Field(idx).JsonPaths();
				assertrx(jsonPaths.size() == 1);
				vectorFields_.PushBack(TagsPathWithSubscripts{metadata.GetTagsPath(jsonPaths[0])});
			}
		} else if (!allRegularFields_) {
			if (idx < metadata.GetPayloadType().NumFields()) {
				regularFields_.PushBack(idx);
				for (const auto& jsonPath : metadata.GetPayloadType().Field(idx).JsonPaths()) {
					regularFields_.PushBack(TagsPathWithSubscripts{metadata.GetTagsPath(jsonPath)});
				}
			} else {
				const auto& idxFields = metadata.GetIndexFields(idx);
				for (const auto field : idxFields) {
					if (const auto* fieldIdx = field.TryIndex()) {
						regularFields_.PushBack(*fieldIdx);
					}
				}
				for (const auto& path : idxFields.Paths()) {
					regularFields_.PushBack(TagsPathWithSubscripts{path});
				}
			}
		}
	} else if (!allRegularFields_) {
		auto tagsPath = metadata.GetTagsPath(field);
		if (!tagsPath.empty()) {
			regularFields_.PushBack(TagsPathWithSubscripts{tagsPath});
		}
	}
}

void FieldsFilter::fill(std::span<const std::string> fields, const NamespaceMetadataView& metadata) {
	for (const auto& fld : fields) {
		add(fld, metadata);
	}
}

std::string FieldsFilter::Dump() const {
	std::stringstream ss;
	ss << "regular: ";
	if (allRegularFields_) {
		ss << "all";
	} else {
		regularFields_.Dump(ss, DumpWithMask_False);
	}
	ss << "\nvector: ";
	if (allVectorFields_) {
		ss << "all";
	} else {
		vectorFields_.Dump(ss, DumpWithMask_False);
	}
	ss << '\n';
	return ss.str();
}

}  // namespace reindexer
