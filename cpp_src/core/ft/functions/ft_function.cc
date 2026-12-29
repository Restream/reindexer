#include "ft_function.h"
#include <algorithm>
#include <cctype>
#include "core/function/function_parser.h"
#include "core/namespace/ns_ft_func_interface.h"
#include "core/payload/fieldsset.h"
#include "core/query/query_impl.h"
#include "core/queryresults/localqueryresults.h"
#include "core/type_consts_helpers.h"
#include "highlight.h"
#include "snippet.h"
#include "tools/errors.h"

namespace reindexer {
namespace {
constexpr std::string_view kErrorFullTextIndexRequired = "Select functions require full-text index on field '{}'";
}

FtFuncStruct::FtFuncStruct(functions::ParsedFunction&& parsed) : functions::ParsedFunction{std::move(parsed)} {
	using namespace std::string_view_literals;
	if (iequals(funcName, "snippet"sv)) {
		func = Snippet();
	} else if (iequals(funcName, "highlight"sv)) {
		func = Highlight();
	} else if (iequals(funcName, "snippet_n"sv)) {
		func = SnippetN();
	} else if (iequals(funcName, "debug_rank"sv)) {
		func = DebugRank();
	}
}

// trim from both ends (in place)
inline void trim(std::string& s) {
	s.erase(s.begin(), std::find_if(s.begin(), s.end(), [](int ch) { return !std::isspace(ch); }));
	s.erase(std::find_if(s.rbegin(), s.rend(), [](int ch) { return !std::isspace(ch); }).base(), s.end());
}

FtFunction::Ptr FtFunctionsHolder::AddNamespace(ConstQueryImpl q, NsFtFuncInterface nm, uint32_t nsid, bool force) {
	if (q.SelectFunctions().empty() && !force) {
		return nullptr;
	} else if (!q.SelectFunctions().empty()) {
		force_only_ = false;
	}

	if (queries_.size() <= nsid) {
		queries_.resize(nsid + 1);
	}
	queries_[nsid] = make_intrusive<FtFunction>(q, nm);
	return queries_[nsid];
}

FtFunction::FtFunction(ConstQueryImpl q, NsFtFuncInterface nm) {
	for (auto& func : q.SelectFunctions()) {
		auto result = functions::FunctionParser::Parse(func);
		if (!result.isFunction) {
			continue;
		}
		createFunc(nm, FtFuncStruct{std::move(result)});
	}
}

FtFuncStruct* FtFunction::findFunction(FieldsSet::Field field) noexcept {
	const auto* index = field.TryIndex();
	const auto* path = field.TryPath();
	const int key = index ? *index : IndexValueType::SetByJsonPath;
	for (auto& [id, fn] : functions_) {
		if (id == key && (index || (path && fn.tagsPath == *path))) {
			return &fn;
		}
	}
	return nullptr;
}

void FtFunction::createFunc(NsFtFuncInterface nm, FtFuncStruct&& data) {
	auto index = nm.getIndexByName(data.field);
	if (!index) {
		trim(data.field);
		index = nm.getIndexByName(data.field);
	}
	if (!index || !IsFullText(nm.getIndexType(*index))) {
		throw Error(errParams, kErrorFullTextIndexRequired, data.field);
	}
	if (std::holds_alternative<FuncNone>(data.func)) {
		return;
	}

	if (IsComposite(nm.getIndexType(*index))) {
		const auto& fields = nm.getIndexFields(*index);
		functions_.reserve(fields.Size());
		for (const auto field : fields) {
			if (findFunction(field)) {
				continue;
			}
			if (const auto* fieldIndex = field.TryIndex()) {
				auto& fn = functions_.emplace_back(*fieldIndex, data).second;
				fn.field = nm.getIndexName(*fieldIndex);
			} else {
				auto& fn = functions_.emplace_back(IndexValueType::SetByJsonPath, data).second;
				fn.tagsPath = field.GetPath();
				fn.field = nm.GetPathName(fn.tagsPath);
			}
		}
	} else if (!findFunction(*index)) {
		data.field = nm.getIndexName(*index);
		functions_.emplace_back(*index, std::move(data));
	}
}

FtCtxData::Ptr FtFunction::CreateCtx(NsFtFuncInterface nm, int indexNo, const FtCtxData::Ptr& cached) {
	const auto indexType = nm.getIndexType(indexNo);
	assertrx_throw(IsFullText(indexType));
	if (functions_.empty()) {
		return cached ? cached : FtCtxData::Create(FtCtxType::kFtCtx);
	}

	FtCtxData::Ptr ctx;
	const auto bindField = [&](FieldsSet::Field field, int fieldNo) {
		if (auto* fn = findFunction(field)) {
			const auto ctxType = std::holds_alternative<DebugRank>(fn->func) ? FtCtxType::kFtAreaDebug : FtCtxType::kFtArea;
			if (!ctx) {
				ctx = cached && cached->type == ctxType ? cached : FtCtxData::Create(ctxType);
			} else if (ctx->type != ctxType) {
				throw Error(errLogic, "The existing calling context type '{}' does not allow this function", int(ctx->type));
			}
			fn->fieldNo = fieldNo;
			fn->ctx = ctx;
		}
	};
	if (IsComposite(indexType)) {
		int fieldNo = 0;
		for (const auto field : nm.getIndexFields(indexNo)) {
			bindField(field, fieldNo++);
		}
	} else {
		bindField(indexNo, 0);
	}
	if (ctx) {
		return ctx;
	}
	return cached ? cached : FtCtxData::Create(FtCtxType::kFtCtx);
}

void FtFunctionsHolder::Process(LocalQueryResults& res) const {
	if (queries_.empty() || force_only_) {
		return;
	}
	bool hasFuncs = false;
	for (auto& q : queries_) {
		if (q) {
			hasFuncs = true;
			break;
		}
	}
	if (!hasFuncs) {
		return;
	}

	bool changed = false;
	for (auto& it : res) {
		ItemRef& item = it.GetItemRef();
		const auto nsid = item.Nsid();
		if (queries_.size() <= nsid) {
			continue;
		}
		if (auto& funcPtr = queries_[nsid]; funcPtr && funcPtr->ProcessItem(item, res.getPayloadType(nsid), res.stringsHolder_)) {
			changed = true;
		}
	}
	res.nonCacheableData = changed;
}

bool FtFunction::ProcessItem(ItemRef& res, const PayloadType& pl_type, std::vector<key_string>& stringsHolder) {
	bool changed = false;
	for (auto& [index, fn] : functions_) {
		if (fn.ctx && std::visit([&](auto& f) { return f.Process(res, pl_type, fn, stringsHolder); }, fn.func)) {
			changed = true;
		}
	}
	return changed;
}

}  // namespace reindexer
