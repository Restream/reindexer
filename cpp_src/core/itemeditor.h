#pragma once

#include <memory>
#include <string_view>

#include "core/cjson/tagspath.h"
#include "core/keyvalue/variant.h"
#include "tools/errors.h"

namespace reindexer {

class ItemImpl;
class TreeNode;
class ItemTreeState;
class RdxContext;

// After a mutation or materialization failure, the item must be discarded.
class [[nodiscard]] ItemEditor {
public:
	explicit ItemEditor(ItemImpl& item) noexcept;
	~ItemEditor();

	ItemEditor(const ItemEditor&) = delete;
	ItemEditor& operator=(const ItemEditor&) = delete;
	ItemEditor(ItemEditor&&) = delete;
	ItemEditor& operator=(ItemEditor&&) = delete;

	void SetField(int field, VariantArray&& values);
	void SetField(std::string_view jsonPath, VariantArray&& values);
	void Embed(const RdxContext& ctx);
	// Read pending tree edits in place. JSON paths may require building the first tuple.
	VariantArray GetField(int field) const;
	VariantArray GetField(std::string_view jsonPath);
	static bool CanSetFieldDirectly(const ItemImpl& item, int field, const VariantArray& values, bool hasPendingTreeChanges);

	Error Status() const noexcept;
	bool HasPendingTreeChanges() const noexcept { return bool(treeState_); }
	TreeNode* TreeRoot() noexcept;
	// Rebuild the payload from pending edits and release the tree.
	ItemImpl& Materialize();

private:
	void checkValid() const;
	void retainTreeValues(TreeNode& node) const;
	static void validateScalarValues(const VariantArray& values);
	void ensureTree();
	void setPayloadField(int field, VariantArray& values);
	void setTreeValue(const TagsPathWithSubscripts&, VariantArray&);

	ItemImpl& item_;
	std::unique_ptr<ItemTreeState> treeState_;
	bool valid_ = true;
	bool needsTuple_ = false;
};

}  // namespace reindexer
