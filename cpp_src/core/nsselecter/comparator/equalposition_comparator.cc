#include "equalposition_comparator.h"

#include <limits.h>
#include <cstddef>
#include <string>

#include "core/cjson/baseencoder.h"
#include "core/cjson/field_extractor_grouping.h"
#include "core/cjson/tagsmatcher.h"
#include "core/payload/payloadiface.h"
#include "tools/errors.h"
#include "tools/stringstools.h"

namespace reindexer {

namespace equal_position_helpers {

Context::Context(const VariantArray& values, CondType cond, const CollateOpts& collate) : cond_{cond}, cmpString_{collate} {
	cmpBool_.SetValues(cond, values);
	cmpInt_.SetValues(cond, values);
	cmpInt64_.SetValues(cond, values);
	cmpString_.SetValues(cond, values);
	cmpDouble_.SetValues(cond, values);
	cmpFloat_.SetValues(cond, values);
	cmpUuid_.SetValues(cond, values);
}

bool Context::Compare(const Variant& v) {
	return v.Type().EvaluateOneOf([&](KeyValueType::Bool) { return cmpBool_.Compare(cond_, static_cast<bool>(v)); },
								  [&](KeyValueType::Int) { return cmpInt_.Compare(cond_, static_cast<int>(v)); },
								  [&](KeyValueType::Int64) { return cmpInt64_.Compare(cond_, static_cast<int64_t>(v)); },
								  [&](KeyValueType::Double) { return cmpDouble_.Compare(cond_, static_cast<double>(v)); },
								  [&](KeyValueType::Float) { return cmpFloat_.Compare(cond_, static_cast<float>(v)); },
								  [&](KeyValueType::String) { return cmpString_.Compare(cond_, static_cast<p_string>(v)); },
								  [&](KeyValueType::Uuid) { return cmpUuid_.Compare(cond_, Uuid{v}); },
								  [](concepts::OneOf<KeyValueType::Null, KeyValueType::Undefined, KeyValueType::Composite,
													 KeyValueType::Tuple, KeyValueType::FloatVector> auto) noexcept { return false; });
}

size_t Context::ApproximateHeapSize() const noexcept {
	return cmpBool_.ApproximateHeapSize() + cmpInt_.ApproximateHeapSize() + cmpInt64_.ApproximateHeapSize() +
		   cmpFloat_.ApproximateHeapSize() + cmpDouble_.ApproximateHeapSize() + cmpString_.ApproximateHeapSize() +
		   cmpUuid_.ApproximateHeapSize();
}

static size_t approximateContextsHeapSize(const std::vector<Context>& contexts) noexcept {
	size_t size = contexts.capacity() * sizeof(Context);
	for (const auto& context : contexts) {
		size += context.ApproximateHeapSize();
	}
	return size;
}

}  // namespace equal_position_helpers

void EqualPositionComparator::BindField(const std::string& name, int field, const VariantArray& values, CondType cond,
										const CollateOpts& collate) {
	fields_.PushBack(field);
	bindField(name, values, cond, collate);
}

void EqualPositionComparator::BindField(const std::string& name, const TagsPath& fieldPath, const VariantArray& values, CondType cond) {
	fields_.PushBack(fieldPath);
	bindField(name, values, cond, CollateOpts{});
}

void EqualPositionComparator::bindField(const std::string& name, const VariantArray& values, CondType cond, const CollateOpts& collate) {
	ctx_.emplace_back(values, cond, collate);
	assertrx_throw(ctx_.size() == fields_.Size());

	name_.append(" ").append(name);
}

bool EqualPositionComparator::Compare(const PayloadValue& pv, IdType /*rowId*/) {
	++totalCalls_;
	ConstPayload pl(payloadType_, pv);
	size_t len = INT_MAX;

	h_vector<VariantArray, 2> vals;
	vals.reserve(fields_.Size());
	for (const auto field : fields_) {
		auto& v = vals.emplace_back();
		if (const auto* index = field.TryIndex()) {
			assertrx_throw(*index < payloadType_.NumFields());
			pl.Get(*index, v);
		} else {
			pl.GetByJsonPath(field.GetPath(), v, KeyValueType::Undefined{});
		}
		len = std::min<size_t>(len, v.size());
	}

	bool res = false;
	for (size_t i = 0; i < len; ++i) {
		bool cmpRes = true;
		for (size_t j = 0; j < fields_.Size(); ++j) {
			assertrx_throw(i < vals[j].size());
			if (!ctx_[j].Compare(vals[j][i])) {
				cmpRes = false;
				break;
			}
		}

		if (cmpRes) {
			res = true;
			break;
		}
	}
	matchedCount_ += int(res);
	return res;
}

size_t EqualPositionComparator::ApproximateHeapSize() const noexcept {
	return equal_position_helpers::approximateContextsHeapSize(ctx_) + approximateStringHeapSize(name_);
}

void GroupingEqualPositionComparator::BindField(const std::string& name, const VariantArray& values, CondType cond,
												const std::string& fieldStr) {
	fieldStrs_.push_back(fieldStr);
	fieldPaths_.emplace_back();
	equal_position_helpers::ParseStrPath(fieldStrs_.back(), fieldPaths_.back());
	TagsPath tagsPath;
	for (auto& v : fieldPaths_.back()) {
		if (v.type == PathPartType::Name) {
			v.tag = tm_->name2tag(v.name);
			if (v.tag.IsEmpty()) {
				throw Error(Error(errParams, "Equal position tag is empty. Name {}", v.name));
			}
			tagsPath.emplace_back(v.tag);
		}
	}
	filters_.emplace_back(FieldsFilter::FromPath(tagsPath));
	ctx_.emplace_back(values, cond, CollateOpts{});

	name_.append(" ").append(name);
}

bool GroupingEqualPositionComparator::Compare(const PayloadValue& pv, IdType /*rowId*/) {
	++totalCalls_;
	ConstPayload pl(payloadType_, pv);
	size_t minLevel = INT_MAX;
	eqPosVals.Clear(fieldPaths_.size());
	for (size_t i = 0; i < fieldPaths_.size(); i++) {
		BaseEncoder<FieldsExtractorGrouping> encoder(tm_, &filters_[i]);
		const std::span<FieldPathPart> p(fieldPaths_[i]);
		unsigned int index;
		FieldEqPosCache ev{eqPosVals, i};
		FieldsExtractorGroupingState state{ev, index, p};
		FieldsExtractorGrouping extractor{state};
		encoder.Encode(pl, extractor);
		minLevel = std::min(minLevel, eqPosVals.LevelSize(i));
	}

	bool res = false;
	for (size_t level = 0; level < minLevel; level++) {
		unsigned cmpFieldCounter = 0;
		for (size_t f = 0; f < fieldPaths_.size(); f++) {
			bool cmpVal = false;
			for (size_t v = 0; v < eqPosVals.ValuesSize(f, level); v++) {
				if (ctx_[f].Compare(eqPosVals.Value(f, level, v))) {
					cmpVal = true;
					break;
				}
			}
			if (cmpVal) {
				cmpFieldCounter++;
			} else {
				break;
			}
		}
		if (cmpFieldCounter == fieldPaths_.size()) {
			res = true;
			break;
		}
	}

	matchedCount_ += int(res);
	return res;
}

size_t GroupingEqualPositionComparator::ApproximateHeapSize() const noexcept {
	size_t size = equal_position_helpers::approximateContextsHeapSize(ctx_) + approximateStringHeapSize(name_) +
				  fieldPaths_.capacity() * sizeof(FieldPath) + filters_.capacity() * sizeof(FieldsFilter) +
				  fieldStrs_.size() * sizeof(std::string);
	for (const auto& path : fieldPaths_) {
		size += path.heap_size();
	}
	for (const auto& str : fieldStrs_) {
		size += approximateStringHeapSize(str);
	}
	return size;
}

namespace equal_position_helpers {

static FieldPathPart parsePathPart(std::string_view str, size_t& index) {
	auto checkIncorrectIndex = [&index, str]() {
		if (index >= str.size()) {
			throw Error(errParams, "Equal position path parse error. Incorrect path");
		}
	};

	FieldPathPart p;
	size_t begin = index;
	checkIncorrectIndex();
	if ((index == 0 && str[0] != '[') || str[index] == '.') {
		if (str[index] == '.') {
			index++;
			begin++;
		}
		while (index < str.size() && (str[index] != '.' && str[index] != '[' && str[index] != ']')) {
			index++;
		}
		if ((index - begin) == 0) {
			throw Error(errParams, "Equal position path parse error. Name is empty");
		}
		p.type = PathPartType::Name;
		p.name = str.substr(begin, index - begin);
		return p;

	} else if (str[index] != '[') {
		throw Error(errParams, "Equal position path parse error. Incorrect symbol '{}'", str[index]);
	} else {
		index++;
		checkIncorrectIndex();
		if (str[index] == '*') {
			p.type = PathPartType::AnyValue;
			index++;
			checkIncorrectIndex();
			if (str[index] != ']') {
				throw Error(errParams, "Equal position path parse error. No symbol ']' after '*'");
			}
			index++;
			return p;
		} else if (str[index] == '#') {
			p.type = PathPartType::ArrayTarget;
			index++;
			checkIncorrectIndex();
			if (str[index] != ']') {
				throw Error(errParams, "Equal position path parse error. No symbol ']' after '#'");
			}
			index++;
			return p;
		} else {
			throw Error(errParams, "Equal position path parse error. Incorrect symbol '{}'", str[index]);
		}
	}
	return p;
}

void ParseStrPath(std::string_view str, FieldPath& path) {
	size_t i = 0;
	while (i < str.size()) {
		FieldPathPart part = parsePathPart(str, i);
		path.emplace_back(std::move(part));
	}
}

}  // namespace equal_position_helpers

void FieldEqPosCacheImpl::AddValue(Variant&& v, size_t fieldIndex, size_t index) {
	if (fieldIndex >= vals_.size()) [[unlikely]] {
		vals_.resize(fieldIndex + 1);
	}

	Resize(fieldIndex, index + 1);
	cache_[vals_[fieldIndex][index]].emplace_back(std::move(v));
}

}  // namespace reindexer
