#pragma once
#include <utility>
#include <vector>
#include "core/cjson/tagspath.h"
#include "core/ft/ftctx.h"
#include "core/function/function_parser.h"
#include "debugrank.h"
#include "highlight.h"
#include "snippet.h"

namespace reindexer {

class ConstQueryImpl;
class LocalQueryResults;
class ItemRef;
class NsFtFuncInterface;

struct FtFuncStruct;

class [[nodiscard]] FuncNone {
public:
	bool Process(ItemRef&, const PayloadType&, const FtFuncStruct&, std::vector<key_string>&) noexcept { return false; }
};

struct [[nodiscard]] FtFuncStruct : public functions::ParsedFunction {
	explicit FtFuncStruct(functions::ParsedFunction&&);

	FtFuncVariant func{std::in_place_type<FuncNone>};
	FtCtxData::Ptr ctx;
	TagsPath tagsPath;
	int fieldNo = 0;
};

/// Represents sql function in a query
/// (like avg(x) or sum(x))
class [[nodiscard]] FtFunction : public intrusive_atomic_rc_base {
public:
	typedef intrusive_ptr<FtFunction> Ptr;
	FtFunction(ConstQueryImpl q, NsFtFuncInterface nm);

	/// Processes selected item to apply sql function.
	/// @param res - ItemRef containing payload value.
	/// @param pl_type - Payload type of item being processed.
	/// @param stringsHolder - Holder for temporary strings
	/// @return bool - result of performing operation.
	bool ProcessItem(ItemRef& res, const PayloadType& pl_type, std::vector<key_string>& stringsHolder);
	FtCtxData::Ptr CreateCtx(NsFtFuncInterface nm, int indexNo, const FtCtxData::Ptr& cached);
	bool Empty() const noexcept { return functions_.empty(); }

private:
	void createFunc(NsFtFuncInterface nm, FtFuncStruct&&);
	FtFuncStruct* findFunction(FieldsSet::Field) noexcept;

	// JSON-path fields use SetByJsonPath as the index and keep the path in the function.
	std::vector<std::pair<int, FtFuncStruct>> functions_;
};

/// Keeps all the select functions for each namespace.
class [[nodiscard]] FtFunctionsHolder {
public:
	/// Creates FtFunction object for a query.
	/// @param q - query that contains sql function.
	/// @param nm - interface to the query namespace's indexes and metadata.
	/// @param nsid - unique ns ID in the query.
	/// @param force - forces to create FtFunction object
	/// even if the list of sql-functions in this query is empty.
	/// @return pointer to FtFunction object or nullptr in case of error.
	FtFunction::Ptr AddNamespace(ConstQueryImpl q, NsFtFuncInterface nm, uint32_t nsid, bool force);
	/// Processing of results of an executed query.
	/// @param res - results of query execution.
	void Process(LocalQueryResults& res) const;

private:
	using MapT = h_vector<FtFunction::Ptr, 4>;

	/// Indicates if object is empty and was created with flag force = true.
	bool force_only_ = true;
	/// Container of sql functions for every namespace.
	MapT queries_;
};
}  // namespace reindexer
