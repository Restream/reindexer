#include "core/itemimpl.h"

#include <algorithm>
#include <memory>
#include "core/cjson/baseencoder.h"
#include "core/cjson/cjsondecoder.h"
#include "core/cjson/cjsontools.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/jsondecoder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/msgpackdecoder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/cjson/protobufdecoder.h"
#include "core/keyvalue/float_vector.h"
#include "core/keyvalue/p_string.h"
#include "core/keyvalue/variant.h"
#include "core/namespace/float_vectors_indexes.h"
#include "estl/gift_str.h"

namespace reindexer {

ItemImpl::ItemImpl() = default;
ItemImpl::~ItemImpl() = default;

ItemImpl::ItemImpl(PayloadType type, const TagsMatcher& tagsMatcher, const FieldsSet& pkFields, std::shared_ptr<const Schema> schema)
	: ItemImplRawData(PayloadValue(type.TotalSize(), nullptr, type.TotalSize() + 0x100)),
	  payloadType_(std::move(type)),
	  tagsMatcher_(tagsMatcher),
	  pkFields_(pkFields),
	  schema_(std::move(schema)) {
	tagsMatcher_.clearUpdated();
}

ItemImpl::ItemImpl(ItemImpl&&) noexcept = default;
ItemImpl& ItemImpl::operator=(ItemImpl&&) noexcept = default;
ItemImpl::ItemImpl(PayloadType type, const TagsMatcher& tagsMatcher, const FieldsSet& pkFields, std::shared_ptr<const Schema> schema,
				   ItemImplRawData&& rawData)
	: ItemImplRawData(std::move(rawData)),
	  payloadType_(std::move(type)),
	  tagsMatcher_(tagsMatcher),
	  pkFields_(pkFields),
	  schema_(std::move(schema)) {}

ItemImpl::ItemImpl(PayloadType type, PayloadValue v, const TagsMatcher& tagsMatcher, std::shared_ptr<const Schema> schema)
	: ItemImplRawData(std::move(v)), payloadType_(std::move(type)), tagsMatcher_(tagsMatcher), schema_{std::move(schema)} {
	tagsMatcher_.clearUpdated();
}

ItemImpl::ItemImpl(PayloadType type, PayloadValue v, const TagsMatcher& tagsMatcher, std::shared_ptr<const Schema> schema,
				   std::shared_ptr<const FieldsFilter> fieldsFilter)
	: ItemImpl{std::move(type), std::move(v), tagsMatcher, std::move(schema)} {
	fieldsFilter_ = std::move(fieldsFilter);
}

PayloadValue& ItemImpl::Value() & { return payloadValue_; }

Payload ItemImpl::GetPayload() { return Payload(payloadType_, payloadValue_); }

ConstPayload ItemImpl::GetConstPayload() const { return ConstPayload(payloadType_, payloadValue_); }

Variant ItemImpl::GetField(int field, unsigned arrayIndex) { return GetPayload().Get(field, arrayIndex); }
void ItemImpl::GetField(int field, VariantArray& values) { GetPayload().Get(field, values); }
size_t ItemImpl::GetFieldLen(int field) { return GetPayload().GetFieldLen(field); }

Error ItemImpl::FromMsgPack(std::string_view buf, size_t& offset) {
	payloadValue_.Clone();
	cjson_ = {};

	Payload pl = GetPayload();
	std::string_view data = createSafeDataCopy(buf);
	pl.Reset();
	ser_.Reset();
	ser_.PutUInt32(0);
	if (msgPackDecoder_) [[unlikely]] {
		return Error(errLogic, "Unable to use FromMsgPack on the same item multiple times. Create new item instead");
	}
	msgPackDecoder_ = std::make_shared<MsgPackDecoder>(data, pl, ser_, tagsMatcher_, offset, floatVectorsHolder_, objectScalarIndexes_);

	Error err = msgPackDecoder_->Decode();
	if (err.ok()) {
		initTupleFrom(std::move(pl), ser_, Shrink_True);
	}
	return err;
}

Error ItemImpl::FromProtobuf(std::string_view buf) {
	payloadValue_.Clone();
	cjson_ = {};

	Payload pl = GetPayload();

	std::string_view data = createSafeDataCopy(buf);

	pl.Reset();
	ser_.Reset();
	ser_.PutUInt32(0);
	ProtobufDecoder decoder(tagsMatcher_, schema_, data, pl, ser_, floatVectorsHolder_, objectScalarIndexes_);
	Error err = decoder.Decode();
	if (err.ok()) {
		initTupleFrom(std::move(pl), ser_, Shrink_True);
	}
	return err;
}

Error ItemImpl::GetMsgPack(WrSerializer& wrser) {
	int startTag = 0;
	ConstPayload pl = GetConstPayload();

	MsgPackEncoder msgpackEncoder(&tagsMatcher_, fieldsFilter_.get());
	const TagsLengths& tagsLengths = msgpackEncoder.GetTagsMeasures(pl);

	MsgPackBuilder msgpackBuilder(wrser, &tagsLengths, &startTag, ObjType::TypePlain, &tagsMatcher_);
	msgpackEncoder.Encode(pl, msgpackBuilder);
	return {};
}

std::string_view ItemImpl::GetMsgPack() {
	ser_.Reset();
	auto err = GetMsgPack(ser_);
	if (!err.ok()) {
		throw err;
	}
	return ser_.Slice();
}

Error ItemImpl::GetProtobuf(WrSerializer& wrser) {
	ConstPayload pl = GetConstPayload();
	ProtobufBuilder protobufBuilder(wrser, ObjType::TypePlain, schema_.get(), &tagsMatcher_);
	ProtobufEncoder protobufEncoder(&tagsMatcher_, fieldsFilter_.get());
	protobufEncoder.Encode(pl, protobufBuilder);
	return {};
}

void ItemImpl::Clear() {
	static const TagsMatcher kEmptyTagsMatcher;
	tagsMatcher_ = kEmptyTagsMatcher;
	precepts_.clear();
	cjson_ = {};
	if (holder_) {
		holder_->clear<true>();
	}
	floatVectorsHolder_ = FloatVectorsHolderVector();
	msgPackDecoder_.reset();
	sourceData_.reset();
	largeJSONStrings_.clear();
	tupleData_.Reset();
	ser_ = WrSerializer();

	GetPayload().Reset();
	payloadValue_.SetLSN(lsn_t());

	unsafe_ = false;
	ns_.reset();
	fieldsFilter_.reset();
	realValue_.Free();
	objectScalarIndexes_.reset();
}

// Construct item from compressed json
void ItemImpl::FromCJSON(std::string_view slice, bool pkOnly, Recoder* recoder) {
	payloadValue_.Clone();
	std::string_view data = createSafeDataCopy(slice);
	cjson_ = {};

	// check tags matcher update
	if (Serializer rdser(data); rdser.GetCTag() == kCTagEnd) {
		const auto tmOffset = rdser.GetUInt32();
		// read tags matcher update
		Serializer tser(data.substr(tmOffset));
		tagsMatcher_.deserialize(tser);
		tagsMatcher_.setUpdated();
		data = data.substr(1 + sizeof(uint32_t), tmOffset - 5);
	}
	const bool pkOnlyDecode = pkOnly && !pkFields_.Empty();
	if (!pkOnlyDecode && !recoder && !fieldsFilter_) {
		cjson_ = data;
	}
	Serializer rdser(data);

	Payload pl = GetPayload();
	pl.Reset();
	ItemImplRawData::HolderT holder;
	if (ser_.Cap() < ((rdser.Len() / 4) * 3)) {
		// Usuallay result ser_'s size will be less, than rdser's size, because of index references. We can't calculate actual proportions,
		// so just expecting x0.75
		ser_.Reserve(rdser.Len());
	}
	CJsonDecoder decoder(pl, rdser, ser_, tagsMatcher_, holder, floatVectorsHolder_, objectScalarIndexes_);

	ser_.Reset();
	ser_.PutUInt32(0);
	if (pkOnlyDecode) {
		if (recoder) [[unlikely]] {
			throw Error(errParams, "ItemImpl::FromCJSON: pkOnly mode is not compatible with non-null recoder");
		}
		decoder.Decode(CJsonDecoder::RestrictingFilter(pkFields_));
	} else {
		if (recoder) {
			decoder.Decode(CJsonDecoder::DefaultFilter(fieldsFilter_.get()), CJsonDecoder::CustomRecoder(*recoder));
		} else {
			decoder.Decode(CJsonDecoder::DefaultFilter(fieldsFilter_.get()));
		}
	}
	if (!holder.empty()) {
		if (!holder_) {
			holder_ = std::make_unique<ItemImplRawData::HolderT>();
		}
		*holder_ = std::move(holder);
	}

	if (!rdser.Eof()) [[unlikely]] {
		throw Error(errParseJson, "Internal error - left unparsed data {}", rdser.Pos());
	}

	initTupleFrom(std::move(pl), ser_, Shrink_True);
}

Error ItemImpl::FromJSON(std::string_view slice, char** endp, bool pkOnly) {
	payloadValue_.Clone();
	std::string_view data = slice;
	cjson_ = {};

	if (!unsafe_) {
		if (endp) {
			size_t len = 0;
			try {
				gason::JsonParser parser(nullptr);
				parser.Parse(data, &len);
				*endp = const_cast<char*>(data.data()) + len;
				sourceData_.reset(new char[len]);
				std::copy(data.begin(), data.begin() + len, sourceData_.get());
				data = std::string_view(sourceData_.get(), len);
			} catch (const gason::Exception& e) {
				return Error(errParseJson, "Error parsing json: '{}'", e.what());
			}
		} else {
			data = createSafeDataCopy(slice);
		}
	}

	size_t len = 0;
	gason::JsonNode node;
	gason::JsonParser parser(&largeJSONStrings_);
	try {
		node = parser.Parse(giftStr(data), endp ? &len : nullptr);
		if (node.value.getTag() != gason::JsonTag::OBJECT) {
			return Error(errParseJson, "Expected json object");
		}
		if (unsafe_ && endp) {
			*endp = const_cast<char*>(data.data()) + len;
		}
	} catch (gason::Exception& e) {
		return Error(errParseJson, "Error parsing json: '{}', pos: {}", e.what(), len);
	}

	// Split parsed json into indexes and tuple
	JsonDecoder decoder(tagsMatcher_, floatVectorsHolder_, objectScalarIndexes_, pkOnly && !pkFields_.Empty() ? &pkFields_ : nullptr);
	Payload pl = GetPayload();
	pl.Reset();

	ser_.Reset();
	ser_.PutUInt32(0);
	auto err = decoder.Decode(pl, ser_, node.value);
	if (err.ok()) {
		initTupleFrom(std::move(pl), ser_, Shrink_True);
	}
	return err;
}

void ItemImpl::FromCJSON(ItemImpl& other, Recoder* recoder) {
	FromCJSON(other.GetCJSON(WithTagsMatcher_False), false, recoder);
	cjson_ = {};
}

std::string_view ItemImpl::GetJSON() {
	ConstPayload pl(payloadType_, payloadValue_);

	JsonEncoder encoder(&tagsMatcher_, fieldsFilter_.get());
	JsonBuilder builder(ser_, ObjType::TypePlain);

	ser_.Reset();
	encoder.Encode(pl, builder);

	return ser_.Slice();
}

std::string_view ItemImpl::GetCJSON(WithTagsMatcher withTagsMatcher) {
	withTagsMatcher &= tagsMatcher_.isUpdated();

	if (!cjson_.empty() && !withTagsMatcher) {
		return cjson_;
	}
	ser_.Reset();
	return GetCJSON(ser_, withTagsMatcher);
}

std::string_view ItemImpl::GetCJSON(WrSerializer& ser, WithTagsMatcher withTagsMatcher) {
	withTagsMatcher &= tagsMatcher_.isUpdated();

	if (!cjson_.empty() && !withTagsMatcher) {
		ser.Write(cjson_);
		return ser.Slice();
	}

	ConstPayload pl(payloadType_, payloadValue_);

	CJsonBuilder builder(ser, ObjType::TypePlain);
	CJsonEncoder encoder(&tagsMatcher_, fieldsFilter_.get());

	if (withTagsMatcher) {
		ser.PutCTag(kCTagEnd);
		auto pos = ser.Len();
		ser.PutUInt32(0);
		encoder.Encode(pl, builder);
		uint32_t tmOffset = ser.Len();
		memcpy(ser.Buf() + pos, &tmOffset, sizeof(tmOffset));
		tagsMatcher_.serialize(ser);
	} else {
		encoder.Encode(pl, builder);
	}

	return ser.Slice();
}

VariantArray ItemImpl::GetValueByJSONPath(std::string_view jsonPath) {
	ConstPayload pl(payloadType_, payloadValue_);
	VariantArray krefs;
	pl.GetByJsonPath(jsonPath, tagsMatcher_, krefs, KeyValueType::Undefined{});
	return krefs;
}

void ItemImpl::BuildTupleIfEmpty() {
	auto pl = GetPayload();
	const auto tuple = pl.Get(0, 0);
	if (std::string_view(tuple).empty()) {
		cjson_ = {};
		WrSerializer ser;
		ser.PutUInt32(0);  // Empty lstring header
		buildPayloadTuple(pl, &tagsMatcher_, ser, objectScalarIndexes_);
		initTupleFrom(std::move(pl), ser, Shrink_True);
	}
}

void ItemImpl::CopyIndexedVectorsValuesFrom(FloatVectorsIndexesValues data) {
	if (data.empty()) {
		return;
	}

	cjson_ = {};
	payloadValue_.Clone();
	floatVectorsHolder_.resize(0);
	Payload pl(payloadType_, payloadValue_);
	floatVectorsHolder_.reserve(data.size());
	if (IsUnsafe()) {
		VariantArray buf;
		for (auto& [idxData, fvVariants] : data) {
			buf.clear<false>();
			buf.reserve(fvVariants.size());
			for (auto& fvVar : fvVariants) {
				if (fvVar.OwnsHeap()) {
					if (floatVectorsHolder_.Add(FloatVector{std::move(fvVar)})) {
						buf.emplace_back(floatVectorsHolder_.Back());
					} else {
						buf.emplace_back(ConstFloatVectorView{});
					}
				} else {
					buf.emplace_back(std::move(fvVar));
				}
			}
			pl.Set(idxData.ptField, buf);
		}
	} else {
		VariantArray buf;
		for (auto& [idxData, fvVariants] : data) {
			buf.clear<false>();
			buf.reserve(fvVariants.size());
			for (auto& fvVar : fvVariants) {
				if (floatVectorsHolder_.Add(FloatVector{std::move(fvVar)})) {
					buf.emplace_back(floatVectorsHolder_.Back());
				} else {
					buf.emplace_back(ConstFloatVectorView{});
				}
			}
			pl.Set(idxData.ptField, buf);
		}
	}
}

void ItemImpl::initTupleFrom(Payload&& pl, WrSerializer& ser, Shrink shrink) {
	// Put tuple to field[0]
	auto oldTuple = std::move(tupleData_);
	tupleData_ = ser.DetachLStr(shrink);
	ser = WrSerializer(oldTuple.DetachChunk());
	pl.Set(0, Variant(p_string(reinterpret_cast<const l_string_hdr*>(tupleData_.Get())), Variant::noHold));
}

std::string_view ItemImpl::createSafeDataCopy(std::string_view slice) {
	if (unsafe_) {
		return slice;
	}
	// The previous buffer must stay alive until the new one is ready: cjson_ may still refer to it
	auto copy = std::make_unique_for_overwrite<char[]>(slice.size());
	std::copy(slice.begin(), slice.end(), copy.get());
	sourceData_ = std::move(copy);
	return std::string_view(sourceData_.get(), slice.size());
}

}  // namespace reindexer
