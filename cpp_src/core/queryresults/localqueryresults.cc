#include "localqueryresults.h"
#include "cluster/sharding/sharding.h"
#include "core/cbinding/resultserializer.h"
#include "core/cjson/baseencoder.h"
#include "core/cjson/cjsonbuilder.h"
#include "core/cjson/csvbuilder.h"
#include "core/cjson/encoderdatasources.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/id_type.h"
#include "core/itemimpl.h"
// NOLINTNEXTLINE(misc-include-cleaner)
#include "core/namespace/namespace.h"
#include "core/nsselecter/joins/item_context.h"
#include "core/nsselecter/joins/iterators.h"
#include "core/nsselecter/joins/results.h"
#include "estl/gift_str.h"
#include "itemrefcache.h"
#include "server/outputparameters.h"
#include "tools/catch_and_return.h"
#include "vendor/gason/gason.h"

#include <forward_list>

namespace reindexer {

namespace {
Error rawWALRecordError() {
	return Error(errParams,
				 "Query results item is a raw WAL record and can not be encoded as a document. Use IsRaw()/GetRaw() to handle it");
}
}  // namespace

void LocalQueryResults::AddNamespace(NamespaceImplPtr ns, [[maybe_unused]] bool noLock) {
	assertrx(noLock);
	const NamespaceImpl* nsPtr = ns.get();
	auto strHolder = ns->strHolder();
	const auto it = std::ranges::find_if(nsData_, [nsPtr](const NsDataHolder& nsData) { return nsData.HoldsPointerTo(nsPtr); });
	if (it != nsData_.cend()) {
		assertrx(it->StrHolderPtr() == strHolder.get());
		return;
	}
	nsData_.emplace_back(std::move(ns), std::move(strHolder));
}

void LocalQueryResults::RemoveNamespace(const NamespaceImpl* ns) {
	const auto it = std::ranges::find_if(nsData_, [ns](const NsDataHolder& nsData) { return nsData.HoldsPointerTo(ns); });
	assertrx(it != nsData_.end());
	nsData_.erase(it);
}

struct [[nodiscard]] LocalQueryResults::Context {
	Context() = default;
	Context(PayloadType type, TagsMatcher tagsMatcher, std::shared_ptr<const FieldsFilter> fieldsFilter,
			std::shared_ptr<const Schema> schema, lsn_t nsIncarnationTag)
		: type_(std::move(type)),
		  tagsMatcher_(std::move(tagsMatcher)),
		  fieldsFilter_(std::move(fieldsFilter)),
		  schema_(std::move(schema)),
		  nsIncarnationTag_(nsIncarnationTag) {}

	PayloadType type_;
	TagsMatcher tagsMatcher_;
	std::shared_ptr<const FieldsFilter> fieldsFilter_;
	std::shared_ptr<const Schema> schema_;
	lsn_t nsIncarnationTag_;
};

#ifndef REINDEX_DEBUG_CONTAINERS
static_assert(LocalQueryResults::kSizeofContext >= sizeof(LocalQueryResults::Context),
			  "LocalQueryResults::kSizeofContext should be >= sizeof(LocalQueryResults::Context)");
static_assert(LocalQueryResults::kSizeofContext % alignof(LocalQueryResults::Context) == 0,
			  "LocalQueryResults::kSizeofContext must be a multiple of alignof(Context)");
static_assert(alignof(LocalQueryResults::Context) <= LocalQueryResults::kAlignContext,
			  "LocalQueryResults::kAlignContext must be >= alignof(Context)");
#endif	// REINDEX_DEBUG_CONTAINERS

LocalQueryResults::LocalQueryResults() noexcept = default;
LocalQueryResults::LocalQueryResults(LocalQueryResults&& obj) noexcept = default;

LocalQueryResults::LocalQueryResults(const ItemRefVector::ConstIterator& begin, const ItemRefVector::ConstIterator& end)
	: items_{begin, end} {}

LocalQueryResults& LocalQueryResults::operator=(LocalQueryResults&& obj) noexcept = default;

LocalQueryResults::~LocalQueryResults() = default;

void LocalQueryResults::SetJoined(const joins::Results& joined) {
	joined_.reset();
	joinedRef_ = const_cast<joins::Results*>(&joined);
}

const joins::Results& LocalQueryResults::Joined() const noexcept {
	if (joinedRef_) {
		return *joinedRef_;
	}
	if (joined_) {
		return *joined_;
	}
	static joins::Results empty;
	return empty;
}

joins::Results& LocalQueryResults::Joined() noexcept {
	if (joinedRef_) {
		return *joinedRef_;
	}
	if (!joined_) {
		joined_ = std::make_unique<joins::Results>();
	}
	return *joined_;
}

void LocalQueryResults::Clear() { *this = LocalQueryResults(); }

void LocalQueryResults::Swap(LocalQueryResults& other) noexcept {
	items_.Swap(other.items_);
	itemDataHolder_.swap(other.itemDataHolder_);
	aggregationResults.swap(other.aggregationResults);
	std::swap(totalCount, other.totalCount);
	std::swap(haveRank, other.haveRank);
	std::swap(nonCacheableData, other.nonCacheableData);
	std::swap(needOutputRank, other.needOutputRank);
	std::swap(outputShardId, other.outputShardId);
	ctxs.swap(other.ctxs);
	std::swap(joined_, other.joined_);
	std::swap(joinedRef_, other.joinedRef_);
	nsData_.swap(other.nsData_);
	stringsHolder_.swap(other.stringsHolder_);
	std::swap(floatVectorsHolder_, other.floatVectorsHolder_);
	explainResults.swap(other.explainResults);
}

// Used to save strings when converting the client result to the server.
// The server item is created, inserted into the result and deleted
// so that the rows are not deleted, they are saved in the results.
void LocalQueryResults::SaveItemData(ItemImplRawData&& itemData) { itemDataHolder_.emplace_back(std::move(itemData)); }

std::string LocalQueryResults::Dump() const {
	std::string buf;
	for (size_t i = 0; i < items_.Size(); ++i) {
		if (i != 0) {
			buf += ',';
		}
		buf += std::to_string(items_.GetItemRef(i).Id().ToNumber());
		if (Joined().empty()) {
			continue;
		}
		ConstIterator itemIt{*this, i};
		auto joinIt = itemIt.GetJoined();
		const auto joinedItemsCount{joinIt.GetItemsCount()};
		if (joinedItemsCount > 0) {
			buf += '[';
			for (auto fieldIt = joinIt.Begin(); fieldIt != joinIt.End(); ++fieldIt) {
				if (fieldIt != joinIt.Begin()) {
					buf += ';';
				}
				for (int j = 0; j < fieldIt.ItemsCount(); ++j) {
					if (j != 0) {
						buf += ',';
					}
					buf += std::to_string(fieldIt[j].Id().ToNumber());
				}
			}
			buf += ']';
		}
	}
	return buf;
}

h_vector<std::string_view, 1> LocalQueryResults::GetNamespaces() const {
	h_vector<std::string_view, 1> ret;
	ret.reserve(ctxs.size());
	for (auto& ctx : ctxs) {
		ret.push_back(ctx.type_.Name());
	}
	return ret;
}

NsShardsIncarnationTags LocalQueryResults::GetIncarnationTags() const {
	NsShardsIncarnationTags ret;
	auto& shardTags = ret.emplace_back();
	shardTags.tags.reserve(ctxs.size());
	for (auto& ctx : ctxs) {
		shardTags.tags.emplace_back(ctx.nsIncarnationTag_);
	}
	return ret;
}

int LocalQueryResults::GetJoinedNsCtxIndex(int nsid, int joinedField) const noexcept {
	const auto& joinsTable{Joined().GetJoinsTable()};
	assertrx(joinsTable.has_value());
	return joinsTable->GetJoinedNsId(nsid, joinedField);
}

template <typename Builder>
class [[nodiscard]] LocalQueryResults::EncoderDatasourceWithJoins final : public IJoinsDatasource<Builder> {
public:
	EncoderDatasourceWithJoins(const joins::Results& joined, const joins::ItemIterator& joinedItemIt, const ContextsVector& ctxs,
							   ConstIterator::NsNamesCache& nsNamesCache, size_t nsid, bool needOutputRank, int outputShardId)
		: joined_(joined),
		  joinsTable_(joined.GetJoinsTable().value()),
		  joinedItemIt_(joinedItemIt),
		  ctxs_(ctxs),
		  nsNamesCache_(nsNamesCache),
		  nsid_(nsid),
		  needOutputRank_(needOutputRank),
		  outputShardId_(outputShardId) {
		if (nsNamesCache.size() <= nsid_) {
			nsNamesCache.resize(nsid_ + 1);
		}
		const size_t joinedFields{static_cast<size_t>(joinedItemIt_.GetFieldsCount())};
		if (nsNamesCache[nsid_].size() < joinedFields) {
			nsNamesCache[nsid_].clear();
			nsNamesCache[nsid_].reserve(joinedFields);
			fast_hash_map<std::string_view, int> namesCounters;
			for (size_t i = 0; i < joinedFields; ++i) {
				const auto& name{ctxs_[joinsTable_.GetJoinedNsId(nsid_, i)].type_.Name()};
				if (auto [it, emplaced] = namesCounters.emplace(name, -1); !emplaced) {
					--it->second;
				}
			}
			for (size_t i = 0; i < joinedFields; ++i) {
				const auto& name{ctxs_[joinsTable_.GetJoinedNsId(nsid_, i)].type_.Name()};
				auto& count{namesCounters[name]};
				if (count < 0) {
					if (count == -1) {
						nsNamesCache[nsid_].emplace_back(name);
					} else {
						count = 1;
						nsNamesCache[nsid_].emplace_back("1_" + name);
					}
				} else {
					nsNamesCache[nsid_].emplace_back(std::to_string(++count) + '_' + name);
				}
			}
		}
	}

	EncoderContext<Builder> BuildFieldJoinsDatasourceContext(size_t joinedField, size_t itemIdx) override {
		const size_t joinedNsId{static_cast<size_t>(joinsTable_.GetJoinedNsId(nsid_, joinedField))};
		if (joinedNsId < joined_.size()) {
			assertrx(static_cast<int>(joinedField) < joinedItemIt_.GetFieldsCount());
			const auto joinedFieldIt{joinedItemIt_.At(joinedField)};
			const auto& itemref{joinedFieldIt[itemIdx]};

			joins::ItemIterator joinedItemIt{joins::ItemIterator{&joined_[joinedNsId], itemref.Id()}};
			const auto joinedItemsCount{joinedItemIt.GetItemsCount()};
			if (joinedItemsCount > 0) {
				datasourcesWithJoins_.emplace_front(joined_, joinedItemIt, ctxs_, nsNamesCache_, joinedNsId, needOutputRank_,
													outputShardId_);

				EncoderContext<Builder> ctx;
				ctx.joins = &datasourcesWithJoins_.front();
				if (outputShardId_ > 0) {
					ctx.fields.shardId = outputShardId_;
				}
				if (needOutputRank_) {
					ctx.fields.rank = joinedFieldIt.GetItemRefRanked(itemIdx).Rank();
				}
				return ctx;
			}
		}
		return {};
	}

	size_t GetFieldsCount() const noexcept override { return joinedItemIt_.GetFieldsCount(); }
	size_t GetRowItemsCount(size_t joinedField) const override final {
		auto fieldIt{joinedItemIt_.At(joinedField)};
		return fieldIt.ItemsCount();
	}
	ConstPayload GetItemPayload(size_t joinedField, size_t itemIdx) override {
		auto fieldIt{joinedItemIt_.At(joinedField)};
		const ItemRef& itemRef{fieldIt[itemIdx]};
		const Context& ctx{getJoinedFieldCtx(joinedField)};
		return ConstPayload(ctx.type_, itemRef.Value());
	}
	const TagsMatcher& GetItemTagsMatcher(size_t joinedField) & noexcept override { return getJoinedFieldCtx(joinedField).tagsMatcher_; }
	const FieldsFilter& GetItemFieldsFilter(size_t joinedField) & noexcept override {
		return *getJoinedFieldCtx(joinedField).fieldsFilter_;
	}
	const std::string& GetItemNamespace(size_t joinedField) & noexcept override { return nsNamesCache_[nsid_][joinedField]; }

	auto GetItemNamespace(size_t) && = delete;
	auto GetItemTagsMatcher(size_t) && = delete;
	auto GetItemFieldsFilter(size_t) && = delete;

private:
	const Context& getJoinedFieldCtx(size_t joinedField) const { return ctxs_[joinsTable_.GetJoinedNsId(nsid_, joinedField)]; }

	const joins::Results& joined_;
	const joins::QueryJoinsTable& joinsTable_;
	const joins::ItemIterator joinedItemIt_;
	const ContextsVector& ctxs_;
	ConstIterator::NsNamesCache& nsNamesCache_;
	const size_t nsid_;
	const bool needOutputRank_;
	const int outputShardId_;
	std::forward_list<EncoderDatasourceWithJoins> datasourcesWithJoins_;
};

void LocalQueryResults::encodeJSON(int idx, WrSerializer& ser, ConstIterator::NsNamesCache& nsNamesCache) const {
	auto& itemRef = items_.GetItemRef(idx);
	if (itemRef.Raw()) [[unlikely]] {
		throw rawWALRecordError();
	}
	if (ctxs.size() <= itemRef.Nsid()) [[unlikely]] {
		assertrx_dbg(ctxs.size() > itemRef.Nsid());	 // This code should be unreachable in normal conditions
		throw Error(errAssert, "Do not have corresponding context for nsid: {} in LocalQueryResults; {} contextes total", itemRef.Nsid(),
					ctxs.size());
	}

	if (itemRef.Value().IsFree()) {
		ser << "{}";
		return;
	}

	auto& nsCtx{ctxs[itemRef.Nsid()]};
	ConstPayload pl(nsCtx.type_, itemRef.Value());
	JsonEncoder encoder(&nsCtx.tagsMatcher_, nsCtx.fieldsFilter_.get());
	JsonBuilder builder(ser, ObjType::TypePlain);
	const auto& joined{Joined()};
	if (!joined.empty()) {
		joins::ItemIterator itemIt{(begin() + idx).GetJoined()};
		const auto joinedItemsCount{itemIt.GetItemsCount()};
		if (joinedItemsCount > 0) {
			EncoderDatasourceWithJoins<JsonBuilder> joinsDs(joined, itemIt, ctxs, nsNamesCache, itemRef.Nsid(), needOutputRank,
															outputShardId);
			EncoderContext<JsonBuilder> encoderCtx;
			encoderCtx.joins = &joinsDs;
			if (needOutputRank) {
				encoderCtx.fields.rank = items_.GetItemRefRanked(idx).Rank();
			}
			if (outputShardId >= 0) {
				encoderCtx.fields.shardId = outputShardId;
			}
			encoder.Encode(pl, builder, encoderCtx);

			return;
		}
	}

	EncoderContext<JsonBuilder> encoderCtx;
	if (needOutputRank) {
		encoderCtx.fields.rank = items_.GetItemRefRanked(idx).Rank();
	}
	if (outputShardId >= 0) {
		encoderCtx.fields.shardId = outputShardId;
	}

	encoder.Encode(pl, builder, encoderCtx);
}

template <typename QR>
joins::ItemIterator LocalQueryResults::IteratorImpl<QR>::GetJoined() const {
	return reindexer::joins::ItemIterator::CreateFrom(*this);
}

template <typename QR>
joins::JoinedItemContext LocalQueryResults::IteratorImpl<QR>::GetJoinedContext(std::vector<ItemRefCache>*) const {
	const auto* qr{Owner()};
	return joins::JoinedItemContext{GetJoined(), &qr->Joined(), *qr};
}

template <typename QR>
Error LocalQueryResults::IteratorImpl<QR>::GetMsgPack(WrSerializer& wrser, bool withHdrLen) noexcept {
	try {
		auto& itemRef = qr_->items_.GetItemRef(idx_);
		if (itemRef.Raw()) [[unlikely]] {
			return rawWALRecordError();
		}
		assertrx(qr_->ctxs.size() > itemRef.Nsid());
		const auto& ctx = qr_->ctxs[itemRef.Nsid()];

		if (itemRef.Value().IsFree()) {
			MsgPackBuilder msgpackBuilder(wrser, ObjType::TypePlain, 0);
			if (withHdrLen) {
				auto slicePosSaver = wrser.StartSlice();
				std::ignore = msgpackBuilder.Object(TagName::Empty(), 0);
			} else {
				std::ignore = msgpackBuilder.Object(TagName::Empty(), 0);
			}
			return {};
		}

		ConstPayload pl(ctx.type_, itemRef.Value());
		MsgPackEncoder msgpackEncoder(&ctx.tagsMatcher_, ctx.fieldsFilter_.get());
		const TagsLengths& tagsLengths = msgpackEncoder.GetTagsMeasures(pl);
		int startTag = 0;
		MsgPackBuilder msgpackBuilder(wrser, &tagsLengths, &startTag, ObjType::TypePlain, const_cast<TagsMatcher*>(&ctx.tagsMatcher_));
		if (withHdrLen) {
			auto slicePosSaver = wrser.StartSlice();
			msgpackEncoder.Encode(pl, msgpackBuilder);
		} else {
			msgpackEncoder.Encode(pl, msgpackBuilder);
		}
	} catch (std::exception& err) {
		err_ = std::move(err);
		return err_;
	}
	return {};
}

template <typename QR>
Error LocalQueryResults::IteratorImpl<QR>::GetProtobuf(WrSerializer& wrser) noexcept {
	try {
		auto& itemRef = qr_->items_.GetItemRef(idx_);
		if (itemRef.Raw()) [[unlikely]] {
			return rawWALRecordError();
		}
		assertrx(qr_->ctxs.size() > itemRef.Nsid());
		const auto& ctx = qr_->ctxs[itemRef.Nsid()];
		if (!ctx.schema_) {
			return Error(errParams, "The schema was not found for Protobuf builder");
		}

		ProtobufEncoder encoder(&ctx.tagsMatcher_, ctx.fieldsFilter_.get());
		ProtobufBuilder builder(wrser, ObjType::TypePlain, ctx.schema_.get(), const_cast<TagsMatcher*>(&ctx.tagsMatcher_));

		auto item = builder.Object(kProtoQueryResultsFields.at(kParamItems));
		auto ItemImpl = item.Object(TagName(ctx.schema_->GetProtobufNsNumber() + 1));

		if (itemRef.Value().IsFree()) {
			return {};
		}

		ConstPayload pl(ctx.type_, itemRef.Value());
		encoder.Encode(pl, builder);
	} catch (std::exception& err) {
		err_ = std::move(err);
		return err_;
	}
	return {};
}

template <typename QR>
Error LocalQueryResults::IteratorImpl<QR>::GetJSON(WrSerializer& ser, bool withHdrLen) noexcept {
	try {
		if (withHdrLen) {
			auto slicePosSaver = ser.StartSlice();
			qr_->encodeJSON(idx_, ser, nsNamesCache);
		} else {
			qr_->encodeJSON(idx_, ser, nsNamesCache);
		}
	} catch (std::exception& err) {
		err_ = std::move(err);
		return err_;
	}
	return {};
}

CsvOrdering LocalQueryResults::MakeCSVTagOrdering(unsigned limit, unsigned offset) const {
	const auto& filter = *ctxs[0].fieldsFilter_;
	const auto* regularFieldsFilter = filter.TryRegularFields();
	const auto* vectorFieldsFilter = filter.TryVectorFields();
	if (regularFieldsFilter && vectorFieldsFilter) {
		std::vector<TagName> ordering;
		ordering.reserve(regularFieldsFilter->Size() + vectorFieldsFilter->Size());
		for (const auto field : *regularFieldsFilter) {
			if (const auto* tag = field.TryIndex(); tag && *tag > 0) {
				ordering.emplace_back(*tag);
			}
		}
		for (const auto field : *vectorFieldsFilter) {
			if (const auto* tag = field.TryIndex(); tag && *tag > 0) {
				ordering.emplace_back(*tag);
			}
		}
		return ordering;
	}

	std::vector<TagName> ordering;
	ordering.reserve(128);
	fast_hash_set<TagName, TagName::Hash> fieldsTmIds;
	WrSerializer ser;
	const auto& tm = getTagsMatcher(0);
	Iterator::NsNamesCache nsNamesCache;
	for (size_t i = offset; i < items_.Size() && i < offset + limit; ++i) {
		ser.Reset();
		encodeJSON(i, ser, nsNamesCache);

		gason::JsonParser parser;
		auto jsonNode = parser.Parse(giftStr(ser.Slice()));

		for (const auto& child : jsonNode) {
			auto [it, inserted] = fieldsTmIds.insert(tm.name2tag(child.key));
			if (inserted && !it->IsEmpty()) {
				ordering.emplace_back(*it);
			}
		}
	}
	return ordering;
}

template <typename QR>
Error LocalQueryResults::IteratorImpl<QR>::GetCSV(WrSerializer& ser, CsvOrdering& ordering) noexcept {
	try {
		auto& itemRef = qr_->items_.GetItemRef(idx_);
		if (itemRef.Raw()) [[unlikely]] {
			return rawWALRecordError();
		}
		assertrx(qr_->ctxs.size() > itemRef.Nsid());
		auto& nsCtx = qr_->ctxs[itemRef.Nsid()];

		if (itemRef.Value().IsFree()) [[unlikely]] {
			return Error(errNotFound, "Item not found");
		}

		ConstPayload pl(nsCtx.type_, itemRef.Value());
		CsvBuilder builder(ser, ordering);
		CsvEncoder encoder(&nsCtx.tagsMatcher_, nsCtx.fieldsFilter_.get());

		if (!qr_->Joined().empty()) {
			joins::ItemIterator itemIt = (qr_->begin() + idx_).GetJoined();
			const auto joinedItemsCount{itemIt.GetItemsCount()};
			if (joinedItemsCount > 0) {
				EncoderDatasourceWithJoins<CsvBuilder> joinsDs(qr_->Joined(), itemIt, qr_->ctxs, nsNamesCache, itemRef.Nsid(),
															   qr_->needOutputRank, qr_->outputShardId);
				EncoderContext<CsvBuilder> encoderCtx;
				encoderCtx.joins = &joinsDs;
				encoder.Encode(pl, builder, encoderCtx);
				return errOK;
			}
		}

		encoder.Encode(pl, builder);
	} CATCH_AND_RETURN
	return errOK;
}

template <typename QR>
Error LocalQueryResults::IteratorImpl<QR>::GetCJSON(WrSerializer& ser, bool withHdrLen) noexcept {
	try {
		auto& itemRef = qr_->items_.GetItemRef(idx_);
		if (itemRef.Raw()) [[unlikely]] {
			return rawWALRecordError();
		}
		const auto nsid = itemRef.Nsid();
		assertrx(qr_->ctxs.size() > nsid);
		const auto& ctx = qr_->ctxs[nsid];

		if (itemRef.Value().IsFree()) [[unlikely]] {
			return Error(errNotFound, "Item not found");
		}

		ConstPayload pl(ctx.type_, itemRef.Value());
		CJsonBuilder builder(ser, ObjType::TypePlain);
		CJsonEncoder cjsonEncoder(&ctx.tagsMatcher_, ctx.fieldsFilter_.get());

		if (withHdrLen) {
			auto slicePosSaver = ser.StartSlice();
			cjsonEncoder.Encode(pl, builder);
		} else {
			cjsonEncoder.Encode(pl, builder);
		}
	} catch (std::exception& err) {
		err_ = std::move(err);
		return err_;
	}
	return {};
}

template <typename QR>
Item LocalQueryResults::IteratorImpl<QR>::GetItem(bool enableHold) {
	auto& itemRef = qr_->items_.GetItemRef(idx_);

	if (itemRef.Raw()) [[unlikely]] {
		return Item(rawWALRecordError());
	}
	if (qr_->ctxs.size() <= itemRef.Nsid()) [[unlikely]] {
		return Item(Error(errNotFound, "QueryResults does not have namespace context and unable to create Item object"));
	}
	const auto& ctx = qr_->ctxs[itemRef.Nsid()];

	if (itemRef.Value().IsFree()) [[unlikely]] {
		return Item(Error(errNotFound, "Item not found"));
	}

	auto item = Item(ctx.type_, itemRef.Value(), ctx.tagsMatcher_, ctx.schema_, ctx.fieldsFilter_);
	item.impl_->payloadValue_.Clone();
	if (enableHold) {
		if (!item.impl_->holder_) {
			item.impl_->holder_ = std::make_unique<ItemImplRawData::HolderT>();
		}
		Payload{ctx.type_, item.impl_->payloadValue_}.CopyStrings(*(item.impl_->holder_));
	}

	item.setID(itemRef.Id());
	return item;
}

void LocalQueryResults::AddItemNoHold(Item& item, lsn_t nsIncarnationTag, bool withData) {
	if (item.GetID().IsValid()) {
		auto ritem = item.impl_;
		if (ctxs.empty()) {
			ctxs.emplace_back(ritem->Type(), ritem->tagsMatcher(), nullptr, ritem->GetSchema(), nsIncarnationTag);
		}
		if (withData) {
			auto& value = ritem->RealValue().IsFree() ? ritem->Value() : ritem->RealValue();
			AddItemRef(item.GetID(), value);
		} else {
			AddItemRef(item.GetID(), PayloadValue());
		}
	}
}

const TagsMatcher& LocalQueryResults::getTagsMatcher(int nsid) const& noexcept { return ctxs[nsid].tagsMatcher_; }

const PayloadType& LocalQueryResults::getPayloadType(int nsid) const& noexcept { return ctxs[nsid].type_; }

const std::shared_ptr<const FieldsFilter>& LocalQueryResults::getFieldsFilter(int nsid) const& noexcept {
	assertrx(size_t(nsid) < ctxs.size());
	return ctxs[nsid].fieldsFilter_;
}

TagsMatcher& LocalQueryResults::getTagsMatcher(int nsid) & noexcept { return ctxs[nsid].tagsMatcher_; }

PayloadType& LocalQueryResults::getPayloadType(int nsid) & noexcept { return ctxs[nsid].type_; }

std::shared_ptr<const Schema> LocalQueryResults::getSchema(int nsid) const noexcept { return ctxs[nsid].schema_; }

int LocalQueryResults::getNsNumber(int nsid) const noexcept {
	assertrx(ctxs[nsid].schema_);
	return ctxs[nsid].schema_->GetProtobufNsNumber();
}

size_t LocalQueryResults::getNamespacesCount() const noexcept { return ctxs.size(); }

void LocalQueryResults::addNSContext(const PayloadType& type, const TagsMatcher& tagsMatcher, std::shared_ptr<const FieldsFilter> filter,
									 std::shared_ptr<const Schema> schema, lsn_t nsIncarnationTag) {
	if (!filter) {
		filter = FieldsFilter::EmptyPtr();
	}
	nonCacheableData = nonCacheableData || filter->HasTagsPaths();

	ctxs.emplace_back(type, tagsMatcher, std::move(filter), std::move(schema), std::move(nsIncarnationTag));
}

void LocalQueryResults::addNSContext(const QueryResults& baseQr, size_t nsid, lsn_t nsIncarnationTag) {
	addNSContext(baseQr.GetPayloadType(nsid), baseQr.GetTagsMatcher(nsid), baseQr.GetFieldsFilter(nsid), baseQr.GetSchema(nsid),
				 std::move(nsIncarnationTag));
}

LocalQueryResults::NsDataHolder::NsDataHolder(LocalQueryResults::NamespaceImplPtr&& _ns, StringsHolderPtr&& strHldr) noexcept
	: nsPtr_{std::move(_ns)}, strHolder_{std::move(strHldr)} {}

template class LocalQueryResults::IteratorImpl<const LocalQueryResults>;
template class LocalQueryResults::IteratorImpl<LocalQueryResults>;

}  // namespace reindexer
