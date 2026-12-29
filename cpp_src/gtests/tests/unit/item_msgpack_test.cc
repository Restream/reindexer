#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/msgpackdecoder.h"
#include "namespace_dataset_test_base.h"
#include "tools/jsontools.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {
using reindexer::Error;

class [[nodiscard]] ItemMsgPack : public NamespaceDatasetTestBase {};

static void generateObject(reindexer::JsonBuilder& builder, const std::string& prefix, ReindexerApi* rtapi) {
	builder.Put(prefix + "ID", rand() % 1000);
	builder.Put(prefix + "Name", rtapi->RandString());
	builder.Put(prefix + "Rating", rtapi->RandString());
	builder.Put(prefix + "Description", rtapi->RandString());
	builder.Put(prefix + "Price", rand() % 1000 + 100);
	builder.Put(prefix + "IMDB", 7.77777777777f);
	builder.Put(prefix + "Subsription", bool(rand() % 100 > 50 ? 1 : 0));
	{
		auto idsArray = builder.Array(prefix + "IDS");
		for (auto id : rtapi->RandIntVector(10, 10, 1000)) {
			idsArray.Put(reindexer::TagName::Empty(), id);
		}
	}
	{
		auto homogeneousArray = builder.Array(prefix + "HomogeneousValues");
		for (int i = 0; i < 20; ++i) {
			if (i % 2 == 0) {
				homogeneousArray.Put(reindexer::TagName::Empty(), rand());
			} else {
				if (i % 5 == 0) {
					homogeneousArray.Put(reindexer::TagName::Empty(), 234.778f);
				} else {
					homogeneousArray.Put(reindexer::TagName::Empty(), rtapi->RandString());
				}
			}
		}
	}
}

static void addObjectsArray(reindexer::JsonBuilder& builder, bool withInnerArray, ReindexerApi* rtapi) {
	size_t size = rand() % 10 + 5;
	reindexer::JsonBuilder array = builder.Array("object");
	for (size_t i = 0; i < size; ++i) {
		reindexer::JsonBuilder obj = array.Object();
		generateObject(obj, "item", rtapi);
		if (withInnerArray && i % 5 == 0) {
			addObjectsArray(obj, false, rtapi);
		}
	}
}

TEST_F(ItemMsgPack, MsgPackEncodingTest) {
	defineDefaultNamespace();

	reindexer::WrSerializer wrSer1;
	std::vector<std::string> items;
	for (int i = 0; i < 100; ++i) {
		reindexer::WrSerializer wrser;
		reindexer::JsonBuilder jsonBuilder(wrser);
		jsonBuilder.Put("id", i);
		jsonBuilder.Put("sparse_field", rand() % 1000);
		jsonBuilder.Put("superID", i * 2);
		jsonBuilder.Put("superName", RandString());
		{
			auto priceArray = jsonBuilder.Array("superPrices");
			for (auto price : RandIntVector(10, 10, 1000)) {
				priceArray.Put(reindexer::TagName::Empty(), price);
			}
		}
		{
			reindexer::JsonBuilder objectBuilder = jsonBuilder.Object("nested1");
			generateObject(objectBuilder, "nested1", this);
			addObjectsArray(objectBuilder, true, this);
		}
		jsonBuilder.Put("superBonus", RuRandString());
		addObjectsArray(jsonBuilder, false, this);
		jsonBuilder.End();

		auto item = NewItem(default_namespace);
		auto err = item.FromJSON(wrser.Slice());
		ASSERT_TRUE(err.ok()) << err.what() << "; " << wrser.Slice();
		Upsert(default_namespace, item);

		reindexer::WrSerializer wrSer2;
		err = item.GetMsgPack(wrSer2);
		ASSERT_TRUE(err.ok()) << err.what();

		err = item.GetMsgPack(wrSer1);
		ASSERT_TRUE(err.ok()) << err.what();

		size_t offset = 0;
		Item item2 = NewItem(default_namespace);
		err = item2.FromMsgPack(std::string_view(reinterpret_cast<const char*>(wrSer2.Buf()), wrSer2.Len()), offset);
		ASSERT_TRUE(err.ok()) << err.what();

		std::string_view json1(item.GetJSON());
		std::string_view json2(item2.GetJSON());
		ASSERT_EQ(json1, json2);
		items.emplace_back(json2);
	}

	QueryResults qr;
	int i = 0;
	size_t length = wrSer1.Len();
	size_t offset = 0;
	while (offset < length) {
		Item item(NewItem(default_namespace));
		auto err = item.FromMsgPack(std::string_view(reinterpret_cast<const char*>(wrSer1.Buf()), wrSer1.Len()), offset);
		ASSERT_TRUE(err.ok()) << err.what();

		rt.Update(default_namespace, item, qr);
		std::string_view json(item.GetJSON());
		ASSERT_EQ(json, items[i++]);
	}

	reindexer::WrSerializer wrSer3;
	for (auto& it : qr) {
		const auto err = it.GetMsgPack(wrSer3, false);
		ASSERT_TRUE(err.ok()) << err.what();
	}

	i = 0;
	offset = 0;
	while (offset < length) {
		Item item(NewItem(default_namespace));
		auto err = item.FromMsgPack(std::string_view(reinterpret_cast<const char*>(wrSer3.Buf()), wrSer3.Len()), offset);
		ASSERT_TRUE(err.ok()) << err.what();

		std::string_view json(item.GetJSON());
		ASSERT_EQ(json, items[i++]);
	}
}

TEST_F(ItemMsgPack, MsgPackFromJson) {
	defineDefaultNamespace();
	constexpr std::string_view json = R"xxx({
				"total_us": 100,
				"prepare_us": 12,
				"indexes_us": 48,
				"postprocess_us": 6,
				"loop_us": 32,
				"general_sort_us": 0,
				"sort_index": "-",
				"sort_by_uncommitted_index": false,
				"selectors": [
					{
						"field": "search",
						"keys": 1,
						"comparators": 0,
						"cost": 18446744073709552000,
						"matched": 90,
						"method": "index",
						"type": "Unsorted"
					}
				]
			})xxx";
	reindexer::WrSerializer msgpackSer;
	reindexer::MsgPackBuilder msgpackBuilder(msgpackSer, reindexer::ObjType::TypeObject, 1);
	msgpackBuilder.Json("my_json", json);
	msgpackBuilder.End();

	reindexer::WrSerializer jsonSer;
	reindexer::JsonBuilder jsonBuilder(jsonSer);
	jsonBuilder.Json("my_json", json);
	jsonBuilder.End();

	Item item1 = NewItem(default_namespace);
	size_t offset = 0;
	Error err = item1.FromMsgPack(msgpackSer.Slice(), offset);
	ASSERT_TRUE(err.ok()) << err.what();

	Item item2 = NewItem(default_namespace);
	err = item2.FromJSON(jsonSer.Slice());
	ASSERT_TRUE(err.ok()) << err.what();

	std::string_view json1(item1.GetJSON());
	std::string_view json2(item2.GetJSON());
	ASSERT_EQ(json1, json2);
}

}  // namespace reindexer_tests
