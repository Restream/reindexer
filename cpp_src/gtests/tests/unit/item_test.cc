#include <algorithm>
#include <array>
#include "core/cjson/jsonbuilder.h"
#include "core/item_tree/item_tree.h"
#include "core/itemeditor.h"
#include "core/itemimpl.h"
#include "core/keyvalue/float_vector.h"
#include "item_move_semantics_api.h"

namespace reindexer_tests {

using reindexer::Query;
using reindexer::Error;
using reindexer::IndexOpts;

TEST(ItemTree, NormalizeArraysThroughObjectAncestors) {
	using namespace reindexer;
	PayloadType type{"docs"};
	type.Add(PayloadFieldType{KeyValueType::String{}, "-tuple", {}, IsArray_False});
	TagsMatcher tags{type, {}};
	IntermediateIndexesData indexes{type, tags};
	ItemsTreeContext context{tags, type, indexes};
	NodeFactory factory;
	auto& root = *factory.CreateObject(nullptr, -1, context);
	auto& outer = root.AddArray(tags.name2tag("items", CanAddField_True), 1);
	auto& object = outer.AddObject(TagName::Empty()).AddObject(tags.name2tag("obj", CanAddField_True));
	auto& nested = object.AddArray(tags.name2tag("values", CanAddField_True), 2);
	auto& first = nested.AddValue(TagName::Empty(), Variant{1}, 0);
	std::ignore = nested.AddValue(TagName::Empty(), Variant{2}, 0);

	object.MarkArraysForNormalization();
	root.NormalizeMarkedArrays();
	ASSERT_TRUE(nested.GetIf<ArrayNode>()->Homogeneous());
	ASSERT_FALSE(nested.GetIf<ArrayNode>()->NeedsNormalization());

	first.UpdateValue(Variant{"text"});
	root.NormalizeMarkedArrays();
	EXPECT_FALSE(nested.GetIf<ArrayNode>()->Homogeneous());
	EXPECT_FALSE(nested.GetIf<ArrayNode>()->NeedsNormalization());

	VariantArray values{Variant{3}, Variant{4}};
	nested.UpdateArray(values);
	root.NormalizeMarkedArrays();
	EXPECT_TRUE(nested.GetIf<ArrayNode>()->Homogeneous());
	EXPECT_FALSE(nested.GetIf<ArrayNode>()->NeedsNormalization());

	nested.Drop(0);
	root.NormalizeMarkedArrays();
	EXPECT_EQ(nested.GetIf<ArrayNode>()->Size(), 1);
	EXPECT_FALSE(nested.GetIf<ArrayNode>()->NeedsNormalization());
}

TEST(ItemTree, AssignScalarToArrayIndexWithoutBuildingTree) {
	using namespace reindexer;
	PayloadType type{"docs"};
	type.Add(PayloadFieldType{KeyValueType::String{}, "-tuple", {}, IsArray_False});
	type.Add(PayloadFieldType{KeyValueType::Int{}, "nums", {"nums"}, IsArray_True});
	TagsMatcher tags{type, {}};
	ItemImpl item{type, tags};
	ItemEditor editor{item};

	editor.SetField(item.FieldIndex("nums"), VariantArray{Variant{9}});
	EXPECT_FALSE(editor.HasPendingTreeChanges());
	const auto values = editor.GetField("nums");
	ASSERT_EQ(values.size(), 1u);
	EXPECT_FALSE(values.IsArrayValue());
	EXPECT_EQ(values.front().As<int>(), 9);
}

TEST_F(ItemMoveSemanticsApi, ReadPendingFieldsWithoutMaterialization) {
	using namespace reindexer;
	constexpr std::string_view json =
		R"({"bookid":1,"nums":[1,2],"arr":[1,[2],[],null,{"x":9}],"obj":{"x":1,"n":null,"a":[3]},"items":[{"x":[7]},{"x":[8,9]},{}],"empty":[],"objs":[{},{}],"one":[7],"n":null})";
	PayloadType type{"docs"};
	type.Add(PayloadFieldType{KeyValueType::String{}, "-tuple", {}, IsArray_False});
	type.Add(PayloadFieldType{KeyValueType::Int{}, "bookid", {"bookid"}, IsArray_False});
	type.Add(PayloadFieldType{KeyValueType::String{}, "title", {"title"}, IsArray_False});
	type.Add(PayloadFieldType{KeyValueType::Int{}, "pages", {"pages"}, IsArray_False});
	type.Add(PayloadFieldType{KeyValueType::Int{}, "nums", {"nums"}, IsArray_True});
	type.Add(PayloadFieldType{KeyValueType::FloatVector{}, "vec", {"vec"}, IsArray_False, FloatVectorDimension{3}});
	type.Add(PayloadFieldType{KeyValueType::FloatVector{}, "vecs", {"vecs"}, IsArray_True, FloatVectorDimension{3}});
	TagsMatcher tags{type, {}};
	ItemImpl source{type, tags};
	ItemImpl expected{type, tags};
	ASSERT_TRUE(source.FromJSON(json, nullptr).ok());
	ASSERT_TRUE(expected.FromJSON(json, nullptr).ok());
	ItemEditor editor{source};
	ItemEditor expectedEditor{expected};
	const std::array<float, 3> vector{1, 2, 3};
	for (auto* e : {&editor, &expectedEditor}) {
		e->SetField("marker", VariantArray{Variant{1}});
		e->SetField(5, VariantArray{Variant{ConstFloatVectorView{vector}}});
		e->SetField(6, VariantArray{Variant{ConstFloatVectorView{vector}}, Variant{ConstFloatVectorView{}}}.MarkArray());
	}
	std::ignore = expectedEditor.Materialize();
	auto* root = editor.TreeRoot();
	ASSERT_NE(root, nullptr);
	const auto checkValues = [](const VariantArray& actual, const VariantArray& expected) {
		ASSERT_EQ(actual.size(), expected.size());
		EXPECT_EQ(actual.IsArrayValue(), expected.IsArrayValue());
		EXPECT_EQ(actual.IsObjectValue(), expected.IsObjectValue());
		for (size_t i = 0; i < actual.size(); ++i) {
			EXPECT_TRUE(actual[i].Type().IsSame(expected[i].Type()));
			if (actual[i].Type().Is<KeyValueType::FloatVector>()) {
				EXPECT_TRUE(std::ranges::equal(ConstFloatVectorView{actual[i]}.Span(), ConstFloatVectorView{expected[i]}.Span()));
			} else {
				EXPECT_EQ(actual[i], expected[i]);
			}
		}
	};
	for (int field = 1; field < type.NumFields(); ++field) {
		VariantArray values;
		expected.GetConstPayload().Get(field, values);
		checkValues(editor.GetField(field), values);
		EXPECT_EQ(editor.TreeRoot(), root);
	}
	for (const char* path :
		 {"arr",	 "arr[0]",	   "arr[99]",	 "arr[*]",	  "arr[1]",	  "arr[1][0]",	   "arr[4]", "arr.x",	 "obj",		 "obj.missing",
		  "items.x", "items[*].x", "items[0].x", "items[0]",  "items[9]", "items.missing", "n",		 "empty",	 "empty[9]", "objs",
		  "nums[9]", "nums[0]",	   "one[9]",	 "bookid[0]", "bookid.x", "missing",	   "obj[0]", "obj.x[0]", "marker"}) {
		SCOPED_TRACE(path);
		checkValues(editor.GetField(path), expected.GetValueByJSONPath(path));
		EXPECT_EQ(editor.TreeRoot(), root);
	}
	editor.SetField("marker", VariantArray{Variant{2}});
	EXPECT_EQ(editor.TreeRoot(), root);
	EXPECT_EQ(editor.GetField("marker").front().As<int>(), 2);

	const auto vectorValues = editor.GetField(5);
	ASSERT_EQ(vectorValues.size(), 1);
	EXPECT_FALSE(vectorValues.front().OwnsHeap());
	const auto vectorView = vectorValues.front().As<ConstFloatVectorView>();
	std::ignore = editor.Materialize();
	EXPECT_TRUE(std::ranges::equal(vectorView.Span(), vector));

	auto item = NewItem(default_namespace);
	ASSERT_TRUE(item.FromJSON(json).ok());
	item["marker"] = 1;
	const Item& readOnly = item;
	EXPECT_EQ(readOnly["pages"].Get<int>(), 0);
	EXPECT_EQ(readOnly["title"].Get<std::string_view>(), "");
	EXPECT_TRUE(VariantArray(readOnly["empty"]).IsArrayValue());
	EXPECT_EQ(VariantArray(readOnly["items[*].x"]).size(), 3);
	item["counter"] = 7;
	EXPECT_EQ(readOnly["counter"].Get<int64_t>(), 7);
	item["marker"] = 2;
	EXPECT_EQ(readOnly["marker"].As<int>(), 2);
	EXPECT_NE(item.GetJSON().find("\"counter\":7"), std::string_view::npos);
}

TEST_F(ItemMoveSemanticsApi, IndexedArraySurvivesUnrelatedFieldUpdate) {
	rt.AddIndex(default_namespace, {"nums", "tree", "int", IndexOpts().Array()});
	for (const char* value : {"[1,2]", "[]", "null", "7", "[1,[2,3]]"}) {
		SCOPED_TRACE(value);
		auto item = NewItem(default_namespace);
		const std::string json = std::string{R"({"bookid":1,"nums":)"} + value + '}';
		const auto err = item.FromJSON(json);
		ASSERT_TRUE(err.ok()) << err.what();

		item["extra"] = 1;
		EXPECT_EQ(item.GetJSON(), json.substr(0, json.size() - 1) + R"(,"extra":1})");

		item["nums"] = std::vector<int>{8};
		EXPECT_EQ(item.GetJSON(), R"({"bookid":1,"nums":[8],"extra":1})");
	}

	auto item = NewItem(default_namespace);
	const auto err = item.FromJSON(R"({"bookid":1})");
	ASSERT_TRUE(err.ok()) << err.what();
	item["nums"] = std::vector<int>{};
	EXPECT_EQ(item.GetJSON(), R"({"bookid":1,"nums":[]})");
}

TEST_F(ItemMoveSemanticsApi, MoveSemanticsOperator) {
	prepareItems();
	verifyAndUpsertItems();
	verifyJsonsOfUpsertedItems();
}

TEST_F(ItemMoveSemanticsApi, StoreFPNANINF) {
	const std::string nsName = "naninf";
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	reindexer::WrSerializer ser;
	reindexer::JsonBuilder builder{ser};
	builder.Put("id", 0);
	builder.Put("pocomaxa", NAN);
	builder.Put("wolverine", INFINITY);
	builder.Put("vielfrass", -INFINITY);
	builder.End();
	Item item(rt.NewItem(nsName));
	auto err = item.FromJSON(ser.Slice());
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(R"json({"id":0,"pocomaxa":null,"wolverine":null,"vielfrass":null})json", item.GetJSON());
}

TEST_F(ItemMoveSemanticsApi, ItemWithSelectFilterSurvivesQueryResults) {
	Item item(rt.NewItem(default_namespace));
	auto err = item.FromJSON(R"json({"bookid":0,"title":"title","pages":200,"price":299,"genreid_fk":3,"authorid_fk":10})json");
	ASSERT_TRUE(err.ok()) << err.what();
	rt.Upsert(default_namespace, item);

	Item selected;
	{
		auto qr = rt.Select(Query(default_namespace).Select(pkField).Where(pkField, CondEq, 0));
		ASSERT_EQ(qr.Count(), 1);
		selected = qr.begin().GetItem(false);
	}

	EXPECT_EQ(selected.GetJSON(), R"json({"bookid":0})json");
}

TEST_F(ItemMoveSemanticsApi, ItemWithoutSelectFilterSurvivesQueryResults) {
	constexpr std::string_view kJSON = R"json({"bookid":0,"title":"title","pages":200,"price":299,"genreid_fk":3,"authorid_fk":10})json";
	constexpr std::string_view kSchema = R"json({
		"type":"object",
		"properties":{
			"bookid":{"type":"integer"},
			"title":{"type":"string"},
			"pages":{"type":"integer"},
			"price":{"type":"integer"},
			"genreid_fk":{"type":"integer"},
			"authorid_fk":{"type":"integer"}
		}
	})json";
	rt.SetSchema(default_namespace, kSchema);

	Item item(rt.NewItem(default_namespace));
	auto err = item.FromJSON(kJSON);
	ASSERT_TRUE(err.ok()) << err.what();
	rt.Upsert(default_namespace, item);

	auto selected{rt.Select(Query(default_namespace).Where(pkField, CondEq, 0)).begin().GetItem(false)};
	EXPECT_EQ(selected.GetJSON(), kJSON);

	Item fromCJSON{rt.NewItem(default_namespace)};
	err = fromCJSON.FromCJSON(selected.GetCJSON());
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(fromCJSON.GetJSON(), kJSON);

	Item fromMsgPack{rt.NewItem(default_namespace)};
	size_t offset = 0;
	err = fromMsgPack.FromMsgPack(selected.GetMsgPack(), offset);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(fromMsgPack.GetJSON(), kJSON);

	reindexer::WrSerializer protobuf;
	err = selected.GetProtobuf(protobuf);
	ASSERT_TRUE(err.ok()) << err.what();

	Item fromProtobuf{rt.NewItem(default_namespace)};
	err = fromProtobuf.FromProtobuf(protobuf.Slice());
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(fromProtobuf.GetJSON(), kJSON);
}

TEST_F(ItemMoveSemanticsApi, FieldsFilterIsAllocatedOnlyForExplicitSelectFilter) {
	auto unfiltered{rt.Select(Query(default_namespace))};
	const auto& defaultFilter{unfiltered.GetFieldsFilter(0)};
	ASSERT_TRUE(defaultFilter);
	EXPECT_EQ(defaultFilter.get(), &reindexer::FieldsFilter::Empty());
	EXPECT_EQ(defaultFilter.use_count(), 0);

	auto filtered{rt.Select(Query(default_namespace).Select(pkField))};
	const auto& explicitFilter{filtered.GetFieldsFilter(0)};
	ASSERT_TRUE(explicitFilter);
	EXPECT_NE(explicitFilter.get(), &reindexer::FieldsFilter::Empty());
	EXPECT_GT(explicitFilter.use_count(), 0);
}

class [[nodiscard]] ItemArrayValidation : public ReindexerApi {};

TEST_F(ItemArrayValidation, PreserveScalarShapeForNewArrayIndex) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"country", "hash", "string", IndexOpts().Array()});
	rt.AddIndex(default_namespace, {"nums", "tree", "int", IndexOpts().Array()});

	auto item = rt.NewItem(default_namespace);
	item["id"] = 1;
	item["country"] = std::string{"UK"};
	item["nums"] = 2;
	item["nums"] = std::vector<int>{7};
	EXPECT_EQ(item["nums[0]"].As<int>(), 7);
	constexpr std::string_view expected = R"({"id":1,"country":"UK","nums":[7]})";
	EXPECT_EQ(item.GetJSON(), expected);
	auto decoded = rt.NewItem(default_namespace);
	ASSERT_TRUE(decoded.FromCJSON(item.GetCJSON()).ok());
	EXPECT_EQ(decoded.GetJSON(), expected);

	auto withExtra = rt.NewItem(default_namespace);
	withExtra["id"] = 2;
	withExtra["country"] = std::vector<std::string>{"US"};
	withExtra["nums"] = 9;
	withExtra["extra"] = 5;
	EXPECT_EQ(withExtra.GetJSON(), R"({"id":2,"country":["US"],"nums":9,"extra":5})");

	auto withEmpty = rt.NewItem(default_namespace);
	withEmpty["id"] = 3;
	withEmpty["country"] = "FR";
	rt.Upsert(default_namespace, withEmpty);
	const auto qr = rt.Select(Query(default_namespace).Where("id", CondEq, 3));
	ASSERT_EQ(qr.Count(), 1u);
	EXPECT_EQ(qr.begin().GetItem().GetJSON(), R"({"id":3,"country":"FR","nums":[]})");
}

TEST_F(ItemArrayValidation, ScalarArrayIndexWithPreceptByPath) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"nums_idx", reindexer::JsonPaths{"nums"}, "hash", "int", IndexOpts().Array()});
	rt.AddIndex(default_namespace, {"len", "hash", "int", IndexOpts()});
	auto item = rt.NewItem(default_namespace);
	item["id"] = 1;
	item["nums_idx"] = 4;
	item.SetPrecepts({"len=flat_array_len(nums)"});
	rt.Upsert(default_namespace, item);
	EXPECT_EQ(item["len"].As<int>(), 1);
	EXPECT_EQ(item.GetJSON(), R"({"id":1,"nums":4,"len":1})");
}

TEST_F(ItemArrayValidation, ItemRejectsNullIndexedArrayElement) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"arr", "hash", "int", IndexOpts().Array()});
	constexpr std::string_view kOriginal = R"({"id":0,"arr":[1,2]})";
	auto original = rt.NewItem(default_namespace);
	ASSERT_TRUE(original.FromJSON(kOriginal).ok());
	rt.Upsert(default_namespace, original);
	for (const auto path : {"arr[0]", "arr[1]", "arr[*]"}) {
		SCOPED_TRACE(path);
		auto item = rt.NewItem(default_namespace);
		ASSERT_TRUE(item.FromJSON(kOriginal).ok());
		EXPECT_THROW((item[path] = reindexer::Variant{}), reindexer::Error);

		QueryResults updated;
		const auto err = rt.reindexer->ExecSQL("UPDATE " + default_namespace + " SET " + path + " = null", updated);
		ASSERT_EQ(err.code(), errParams) << err.what();
		auto stored = rt.Select(Query(default_namespace));
		ASSERT_EQ(stored.Count(), 1u);
		EXPECT_EQ(stored.begin().GetItem().GetJSON(), kOriginal);
	}
}

#define EXPECT_EXCEPTION(x, code_val, text_val)                          \
	try {                                                                \
		x;                                                               \
		EXPECT_TRUE(false) << "Expecting an exception during this call"; \
	} catch (Error & e) {                                                \
		EXPECT_EQ(e.code(), code_val);                                   \
		EXPECT_EQ(e.what(), text_val);                                   \
	} catch (...) {                                                      \
		EXPECT_TRUE(false) << "Unexpected exception";                    \
	}

TEST_F(ItemArrayValidation, MultiDimensionalArrayItemsErrors) {
	using reindexer::Variant;
	using reindexer::VariantArray;

	constexpr std::string_view indexedArrayField = "indexed_array_field";
	const std::string indexedSparseArrayField = "indexed_sparse_array_field";

	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace,
						   {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
							IndexDeclaration{indexedArrayField, "tree", "double", IndexOpts().Array(), 0},
							IndexDeclaration{indexedSparseArrayField, "tree", "double", IndexOpts().Array().Sparse(), 0}});

	auto testSet = [this](std::string_view field) {
		SCOPED_TRACE(fmt::format("Running tests for '{}'", field));

		constexpr std::string_view kCompositeErrorText("Unable to use 'composite'-value (object, array of objects, etc) to modify item");
		constexpr std::string_view kTupleErrorText("Unable to use 'tuple'-value (array of arrays, array of points, etc) to modify item");

		// Set tuple to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = Variant{VariantArray::Create({1, 2, 3})}, errParams, kTupleErrorText);
		// Set another tuple to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = Variant{VariantArray::Create({1})}, errParams, kTupleErrorText);
		// Set empty tuple to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = Variant{VariantArray::Create(std::initializer_list<int>{})}, errParams,
						 kTupleErrorText);
		// Set tuple to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] =
							 VariantArray::Create(Variant{VariantArray::Create({1, 2, 3})}, Variant{VariantArray::Create({5, 2})}),
						 errParams, kTupleErrorText);
		// Set array of tuple and int to the field
		// EXPECT_THROW, Error);
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = VariantArray::Create(Variant{1}, Variant{VariantArray::Create({5, 2})}),
						 errParams, kTupleErrorText);
		// Set composite to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = reindexer::PayloadValue(), errParams, kCompositeErrorText);
		// Set array of composite and int to the field
		EXPECT_EXCEPTION(rt.NewItem(default_namespace)[field] = VariantArray::Create(Variant{1}, Variant{reindexer::PayloadValue()}),
						 errParams, kCompositeErrorText);
		// Set point-value to the field
		Item item(rt.NewItem(default_namespace));
		const auto kTestPoint = reindexer::Point(1.0, 2.0);
		EXPECT_NO_THROW(item[field] = kTestPoint);
		EXPECT_EQ(item[field].As<reindexer::Point>(), kTestPoint);
	};

	testSet("some_non_idx_field_112211");
	testSet(indexedArrayField);
	testSet(indexedSparseArrayField);
}

#undef EXPECT_EXCEPTION

}  // namespace reindexer_tests
