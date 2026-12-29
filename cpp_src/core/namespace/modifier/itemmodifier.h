#pragma once

#include <bitset>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include "core/function/expression_ast.h"
#include "core/id_type.h"
#include "core/item_tree/intermediate_indexes_data.h"
#include "core/item_tree/item_tree.h"
#include "core/namespace/float_vectors_indexes.h"
#include "core/payload/payloadiface.h"
#include "rollback.h"
#include "tools/serilize/wrserializer.h"
#include "updates/updaterecord.h"

namespace reindexer {

class IndexesCacheCleaner;
class IndexingVerdicts;
class NamespaceImpl;
class NsContext;
class RdxContext;
class StringsHolder;
class UpsertEmbedder;
class UpdateEntry;
class Variant;
class VariantArray;

namespace functions {
class PrecomputedValues;
}  // namespace functions

namespace ns_item_modify {

class [[nodiscard]] ItemModifier {
public:
	ItemModifier(const std::vector<UpdateEntry>&, NamespaceImpl& ns, UpdatesContainer& replUpdates, const NsContext& ctx,
				 const functions::PrecomputedValues& precomputedValues);
	ItemModifier(const ItemModifier&) = delete;
	ItemModifier& operator=(const ItemModifier&) = delete;
	ItemModifier(ItemModifier&&) = delete;
	ItemModifier& operator=(ItemModifier&&) = delete;

	bool Modify(IdType itemId, const NsContext& ctx, UpdatesContainer& pendedRepl);
	const PayloadValue& GetPayloadValueBackup() const noexcept { return rollbackState_.GetPayloadValueBackup(); }
	FloatVectorsIndexesValues TakeVectorsBeforePkChange() {
		return rollbackState_.IsPkModified() ? std::move(vectorsBeforePkChange_) : FloatVectorsIndexesValues{};
	}

private:
	using CompositeFlags = h_vector<bool, 32>;
	class [[nodiscard]] FieldData {
	public:
		struct [[nodiscard]] BoundExpression {
			std::shared_ptr<const ExpressionAst> ast;
			std::vector<UpdateExprFieldBinding> fieldBindings;
		};

		/// Does not change namespace's tagsmatcher
		FieldData(const UpdateEntry& entry, const NamespaceImpl& ns);
		/// Adds new field into the namespace's tagsmatcher, if it does not exist
		void Init(NamespaceImpl& ns, CompositeFlags& affectedComposites);
		const UpdateEntry& Details() const noexcept { return entry_; }
		const TagsPathWithSubscripts& Tagspath() const noexcept { return tagsPath_; }
		const TagsPathWithSubscripts& TagspathWithLastIndex() const noexcept {
			return tagsPathWithLastIndex_ ? *tagsPathWithLastIndex_ : tagsPath_;
		}
		std::optional<TagIndex> ArrayIndex() const noexcept { return arrayIndex_; }
		int Index() const noexcept { return fieldIndex_; }
		bool IsIndex() const noexcept { return isIndex_; }
		bool IsUpdateArrayPart() const noexcept { return isUpdateArrayPart_; }
		bool AffectsIndexingCondition() const noexcept { return affectsIndexingCondition_; }
		std::string_view Name() const noexcept;
		BoundExpression& Expression() {
			assertrx_throw(expression_);
			return *expression_;
		}

	private:
		struct [[nodiscard]] PathData {
			std::string jsonPath;
			TagsPath tagsPath;
			unsigned indexesCountInPath = 0;
			unsigned tailIndexesInPath = 0;
		};

		PathData preprocIndexedTagsPath(const TagsMatcher& tm, const TagsPathWithSubscripts& tp);
		bool initFromSimpleIndexName(std::string_view name, const NamespaceImpl& ns);
		bool initFromSimpleJsonPath(std::string_view name, const NamespaceImpl& ns);
		bool initFromIndexedIndexName(const NamespaceImpl& ns, const PathData& pathData, const TagsPathWithSubscripts& indexedTagsPath);
		void initFromIndexedPath(std::string_view name, const NamespaceImpl& ns, TagsMatcher& tm);
		static TagsPath getTagsPathByIndexField(int& field, const NamespaceImpl& ns);
		void bindExpression(const NamespaceImpl& ns);

		void appendAffectedIndexes(const NamespaceImpl& ns, CompositeFlags& affectedComposites);

		const UpdateEntry& entry_;
		std::optional<BoundExpression> expression_;
		TagsPathWithSubscripts tagsPath_;
		std::optional<TagsPathWithSubscripts> tagsPathWithLastIndex_;
		int fieldIndex_{IndexValueType::SetByJsonPath};
		std::optional<TagIndex> arrayIndex_;
		bool isIndex_{false};
		bool isUpdateArrayPart_{false};
		bool affectsIndexingCondition_{false};
	};

	struct [[nodiscard]] VectorIndex {
		int vecField;
		h_vector<int, 2> autoEmbeddingFields;
	};

	struct [[nodiscard]] EmbeddingIndex {
		int autoEmbeddingField;
		h_vector<int, 2> vecFields;
	};

	class [[nodiscard]] EmbedderHelper {
	public:
		explicit EmbedderHelper(const NamespaceImpl& ns) noexcept : ns_(ns) {}
		void Init();
		void InitSkipVectorIndexes(const std::vector<FieldData>& fieldsToModify);
		bool IsAutoEmbeddingVectorIndex(int index) const noexcept { return !autoEmbeddingFieldsForVectorIndex(index).empty(); }
		const h_vector<int, 2>& GetVectorIndexForAutoEmbeddingField(int index) const;
		bool TestSkipVectorIndex(int vectorIndex) const noexcept { return skipVectorIndexes_.test(vectorIndex); }
		const h_vector<int, 4>& GetVectorIndexesToModify() const noexcept { return vectorIndexesToModify_; }
		void AddVectorIndexToModify(const h_vector<int, 2>& indexes);
		void AddVectorIndexToModify(int index);

	private:
		template <typename I>
		void addToIndex(int index, int vectorIndex, h_vector<I, 2>& indexContainer);
		const h_vector<int, 2>& autoEmbeddingFieldsForVectorIndex(int field) const noexcept;

		h_vector<EmbeddingIndex, 2> autoEmbeddingIndexesList_;
		h_vector<VectorIndex, 2> vectorIndexesList_;

		std::bitset<kMaxIndexes> skipVectorIndexes_;

		h_vector<int, 4> vectorIndexesToModify_;

		const NamespaceImpl& ns_;
	};

	void deleteItemFromComposite(IdType itemId, auto& indexesCacheCleaner);
	void insertItemIntoComposite(IdType itemId, const IndexingVerdicts& verdicts, auto& indexesCacheCleaner);
	void reconcileIndexingConditions(IdType itemId, const IndexingVerdicts& before, const IndexingVerdicts& after,
									 IndexesCacheCleaner& indexesCacheCleaner, StringsHolder& strHolder);

	void collectEmbeddingChanges(TreeNode& root, ConstPayload& oldPayload);
	void prepareEmbedding(IdType itemId, const RdxContext& rdxContext, TreeNode& root, ConstPayload& oldPayload);

	bool isPayloadModify(Payload& pl);
	void directPayloadModify(Payload& pl, IdType itemId, const IndexingVerdicts& verdicts, IndexesCacheCleaner& indexesCacheCleaner,
							 StringsHolder& strHolder);
	void cjsonTreeModify(Payload& pl, IdType itemId, const IndexingVerdicts& verdicts, IndexesCacheCleaner& indexesCacheCleaner,
						 StringsHolder& strHolder, UpdatesContainer& replUpdates, const NsContext& ctx);
	void processFieldModeSet(TreeNode& root, FieldData& field, ConstPayload& cpl, VariantArray& values, IdType itemId);
	void processFieldModeSetJson(TreeNode& root, FieldData& field, ConstPayload& cpl, const VariantArray& values, IdType itemId);
	void processFieldModeDrop(TreeNode& root, FieldData& field, ConstPayload& cpl, IdType itemId);
	void materializeFloatVectorIndex(TreeNode& root, ConstPayload& cpl, IdType itemId, int index);
	void materializeAffectedFloatVectorNodes(TreeNode& root, const FieldData& field, ConstPayload& cpl, IdType itemId);
	void materializeChangedFloatVectorNodes(TreeNode& root, ConstPayload& cpl, IdType itemId);
	void materializeChangedFloatVectorIndexes(ConstPayload& cpl, IdType itemId);

	void processNodeSet(TreeNode& node, TreeNode& root, VariantArray& values, ConstPayload& cpl, IdType itemId);

	void prepareIndexChanges(TreeNode& root, ConstPayload& oldPayload);
	void applyIndexChanges(IdType itemId, const IndexingVerdicts& verdicts, IndexesCacheCleaner& indexesCacheCleaner,
						   StringsHolder& strHolder, Payload* directPayload);
	void updateIndex(IdType itemId, int index, const VariantArray& oldKeys, const VariantArray& newKeys, VariantArray& res,
					 MatchesCondition matches, IndexesCacheCleaner& indexesCacheCleaner, StringsHolder& strHolder);
	void saveUpdatedFloatVector(int index, const VariantArray& values);
	void saveVectorsBeforePkChange(IdType itemId);

	void updatePayload(Payload& pl, TreeNode& root, IdType itemId, IndexesCacheCleaner& indexesCacheCleaner, StringsHolder& strHolder,
					   Variant cjsonV);

	NamespaceImpl& ns_;
	const std::vector<UpdateEntry>& updateEntries_;
	std::vector<FieldData> fieldsToModify_;

	RollbackState rollbackState_;
	CompositeFlags affectedComposites_;
	bool conditionFieldsModified_{false};
	bool affectedCompositePK_ = false;
	int nonCompositePKIndex_ = -1;
	FloatVectorsIndexesValues vectorsBeforePkChange_;

	EmbedderHelper embedderHelper_;

	IntermediateIndexesData indexData_;
	const functions::PrecomputedValues& precomputedValues_;

	NodeFactory creator_;
	std::vector<IndexedArrayData> arrayBuf_;
	ItemsTreeContext ci_;
	WrSerializer wrser_;
};

}  // namespace ns_item_modify
}  // namespace reindexer
