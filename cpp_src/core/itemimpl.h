#pragma once

#include <memory>
#include <vector>

#include "core/cjson/tagsmatcher.h"
#include "core/keyvalue/variant.h"
#include "core/payload/payloadiface.h"
#include "itemimplrawdata.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer {

class MsgPackDecoder;
class Namespace;
class Recoder;
class Schema;
struct FloatVectorsIndexesValues;
class ItemEditor;

class [[nodiscard]] ItemImpl : public ItemImplRawData {
	friend class Item;
	friend class ItemEditor;

public:
	ItemImpl();
	~ItemImpl();
	// Construct empty item
	ItemImpl(PayloadType type, const TagsMatcher& tagsMatcher, const FieldsSet& pkFields = {}, std::shared_ptr<const Schema> schema = {});
	// Construct empty item
	ItemImpl(PayloadType type, const TagsMatcher& tagsMatcher, const FieldsSet& pkFields, std::shared_ptr<const Schema> schema,
			 ItemImplRawData&& rawData);
	ItemImpl(PayloadType type, PayloadValue v, const TagsMatcher& tagsMatcher, std::shared_ptr<const Schema> schema = {});

	ItemImpl(const ItemImpl&) = delete;
	ItemImpl(ItemImpl&&) noexcept;
	ItemImpl& operator=(ItemImpl&&) noexcept;
	ItemImpl& operator=(const ItemImpl&) = delete;

	Variant GetField(int field, unsigned arrayIndex = 0);
	void GetField(int field, VariantArray&);
	size_t GetFieldLen(int field);
	FieldsSet PkFields() const { return pkFields_; }
	TagName NameTag(std::string_view name) const { return tagsMatcher_.name2tag(name); }
	int FieldIndex(std::string_view name) const {
		int field = IndexValueType::NotSet;
		if (payloadType_.FieldByName(name, field)) {
			return field;
		}
		return IndexValueType::NotSet;
	}

	VariantArray GetValueByJSONPath(std::string_view jsonPath);

	std::string_view GetJSON();
	Error FromJSON(std::string_view slice, char** endp = nullptr, bool pkOnly = false);
	void FromCJSON(ItemImpl& other, Recoder*);

	std::string_view GetCJSON(WithTagsMatcher = WithTagsMatcher_False);
	std::string_view GetCJSON(WrSerializer& ser, WithTagsMatcher = WithTagsMatcher_False);
	void FromCJSON(std::string_view slice, bool pkOnly = false, Recoder* = nullptr);
	Error FromMsgPack(std::string_view sbuf, size_t& offset);
	Error FromProtobuf(std::string_view sbuf);
	Error GetMsgPack(WrSerializer& wrser);
	std::string_view GetMsgPack();
	Error GetProtobuf(WrSerializer& wrser);

	const PayloadType& Type() const& noexcept { return payloadType_; }
	PayloadValue& Value() &;
	PayloadValue& RealValue() & noexcept { return realValue_; }
	Payload GetPayload();
	ConstPayload GetConstPayload() const;
	std::shared_ptr<const Schema> GetSchema() const noexcept { return schema_; }

	TagsMatcher& tagsMatcher() noexcept { return tagsMatcher_; }
	std::shared_ptr<const Schema>& schema() & noexcept { return schema_; }

	void SetPrecepts(std::vector<std::string>&& precepts) { precepts_ = std::move(precepts); }
	const std::vector<std::string>& GetPrecepts() const& noexcept { return precepts_; }
	void Unsafe(bool enable) noexcept { unsafe_ = enable; }
	bool IsUnsafe() const noexcept { return unsafe_; }
	void Clear();
	void SetNamespace(const std::shared_ptr<Namespace>& ns) noexcept { ns_ = ns; }
	std::weak_ptr<Namespace> GetNamespace() const noexcept { return ns_; }
	void BuildTupleIfEmpty();
	/**
	 * @brief Copies vectors' values into ItemImpl::payloadValue.
	 * Be default this method creates and stores full vector's data copy.
	 * If item is marked 'unsafe', then resulting payload value will contain view, pointing into index structures directly
	 * and any modification of those indexes may break the references.
	 */
	void CopyIndexedVectorsValuesFrom(FloatVectorsIndexesValues data);

private:
	ItemImpl(PayloadType, PayloadValue, const TagsMatcher&, std::shared_ptr<const Schema>, std::shared_ptr<const FieldsFilter>);

	void initTupleFrom(Payload&&, WrSerializer&, Shrink);
	std::string_view createSafeDataCopy(std::string_view slice);

	// Index fields payload data
	PayloadType payloadType_;
	PayloadValue realValue_;
	TagsMatcher tagsMatcher_;
	FieldsSet pkFields_;
	std::shared_ptr<const Schema> schema_;

	WrSerializer ser_;

	bool unsafe_ = false;
	std::weak_ptr<Namespace> ns_;
	std::shared_ptr<const FieldsFilter> fieldsFilter_;
	ScalarIndexesSetT objectScalarIndexes_;
};

}  // namespace reindexer
