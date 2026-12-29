#include "reindexer_api.h"
#include "tools/timetools.h"

namespace reindexer_tests {
using reindexer::Query;

using reindexer::IndexOpts;

class [[nodiscard]] ItemPrecepts : public ReindexerApi {
protected:
	const std::string updatedTimeSecFieldName_ = "updated_time_sec";
	const std::string updatedTimeMsecFieldName_ = "updated_time_msec";
	const std::string updatedTimeUsecFieldName_ = "updated_time_usec";
	const std::string updatedTimeNsecFieldName_ = "updated_time_nsec";
	const std::string serialFieldName_ = "serial_field_int";
	const std::string idIdxName_ = "id";
	const std::string stringField_ = "string_field";
	const int idNum_ = 1;
	const uint8_t upsertTimes_ = 3;
};

static void checkItemsEqual(reindexer::Item& lhs, reindexer::Item& rhs) {
	using reindexer::Variant;
	for (auto idx = 1; idx < lhs.NumFields(); idx++) {
		auto field = lhs[idx].Name();
		ASSERT_TRUE(lhs[field].operator Variant() == rhs[field].operator Variant());
	}
}

TEST_F(ItemPrecepts, UpsertWithPrecepts) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{updatedTimeSecFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{updatedTimeMsecFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{updatedTimeUsecFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{updatedTimeNsecFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{serialFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{stringField_, "text", "string", IndexOpts(), 0}});

	Item item = NewItem(default_namespace);
	item[idIdxName_] = idNum_;

	{
		// Set precepts
		std::vector<std::string> precepts = {updatedTimeSecFieldName_ + "=NOW()",	   updatedTimeMsecFieldName_ + "=NOW(msec)",
											 updatedTimeUsecFieldName_ + "=NOW(usec)", updatedTimeNsecFieldName_ + "=NOW(nsec)",
											 serialFieldName_ + "=SERIAL()",		   stringField_ + "=SERIAL()"};
		item.SetPrecepts(std::move(precepts));
	}

	// Upsert item a few times
	for (int i = 0; i < upsertTimes_; i++) {
		rt.Upsert(default_namespace, item);
	}

	// Get item
	auto res = rt.ExecSQL("SELECT * FROM " + default_namespace + " WHERE id=" + std::to_string(idNum_));
	for (auto it : res) {
		item = it.GetItem(false);
		for (auto idx = 1; idx < item.NumFields(); idx++) {
			auto field = item[idx].Name();

			if (field == updatedTimeSecFieldName_) {
				int64_t value = item[field].Get<int64_t>();
				ASSERT_LE(reindexer::getTimeNow(reindexer::TimeUnit::sec) - value, 1)
					<< "Precept function `now()/now(sec)` doesn't work properly";
			} else if (field == updatedTimeMsecFieldName_) {
				int64_t value = item[field].Get<int64_t>();
				ASSERT_LT(reindexer::getTimeNow(reindexer::TimeUnit::msec) - value, 1000)
					<< "Precept function `now(msec)` doesn't work properly";
			} else if (field == updatedTimeUsecFieldName_) {
				int64_t value = item[field].Get<int64_t>();
				ASSERT_LT(reindexer::getTimeNow(reindexer::TimeUnit::usec) - value, 1000000)
					<< "Precept function `now(usec)` doesn't work properly";
			} else if (field == updatedTimeNsecFieldName_) {
				int64_t value = item[field].Get<int64_t>();
				ASSERT_LT(reindexer::getTimeNow(reindexer::TimeUnit::nsec) - value, 1000000000)
					<< "Precept function `now(nsec)` doesn't work properly";
			} else if (field == serialFieldName_) {
				int64_t value = item[field].Get<int64_t>();
				ASSERT_EQ(value, upsertTimes_) << "Precept function `serial()` didn't increment a value";
			} else if (field == stringField_) {
				auto value = item[field].Get<std::string_view>();
				ASSERT_EQ(value, std::to_string(upsertTimes_)) << "Precept function `serial()` didn't increment a value";
			}
		}
	}
}

TEST_F(ItemPrecepts, PreceptAfterDroppingPrecedingIndex) {
	const std::string intField = "int_field";
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{stringField_, "hash", "string", IndexOpts(), 0},
											   IndexDeclaration{intField, "hash", "int", IndexOpts(), 0}});
	auto item = NewItem(default_namespace);
	const auto err = item.FromJSON(R"({"id":1,"string_field":"original","int_field":7})");
	ASSERT_TRUE(err.ok()) << err.what();
	item.SetPrecepts({intField + "=SERIAL()"});

	// intField now occupies the slot that stringField still has in item.
	rt.DropIndex(default_namespace, stringField_);
	rt.Upsert(default_namespace, item);

	auto qr = rt.Select(Query(default_namespace));
	ASSERT_EQ(qr.Count(), 1u);
	const auto stored = qr.begin().GetItem();
	EXPECT_EQ(stored[intField].Get<int>(), 1);
	EXPECT_EQ(stored[stringField_].Get<std::string_view>(), "original");
}

TEST_F(ItemPrecepts, SerialFallsBackToPre511FieldName) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, reindexer::IndexDef{idIdxName_, "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"serial_idx", reindexer::JsonPaths{"legacy_serial"}, "hash", "int64", IndexOpts()});

	const std::string legacyKey = std::string(kSerialPrefix) + "legacy_serial";
	const std::string canonicalKey = std::string(kSerialPrefix) + "serial_idx";
	auto err = rt.reindexer->PutMeta(default_namespace, legacyKey, "7");
	ASSERT_TRUE(err.ok()) << err.what();

	Item item = NewItem(default_namespace);
	item[idIdxName_] = idNum_;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 8);

	std::string data;
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "8");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "7");

	// Canonical is 8, legacy is raised to 20: the next value follows the larger counter.
	err = rt.reindexer->PutMeta(default_namespace, legacyKey, "20");
	ASSERT_TRUE(err.ok()) << err.what();
	item = NewItem(default_namespace);
	item[idIdxName_] = idNum_ + 1;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 21);
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "21");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "20");

	// Legacy is 20, canonical is raised to 40: the next value follows the larger counter.
	err = rt.reindexer->PutMeta(default_namespace, canonicalKey, "40");
	ASSERT_TRUE(err.ok()) << err.what();
	item = NewItem(default_namespace);
	item[idIdxName_] = idNum_ + 2;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 41);
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "41");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "20");

	// Canonical meta is removed: the counter is recreated from the legacy value.
	err = rt.reindexer->DeleteMeta(default_namespace, canonicalKey);
	ASSERT_TRUE(err.ok()) << err.what();
	item = NewItem(default_namespace);
	item[idIdxName_] = idNum_ + 3;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 21);
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "21");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "20");

	// Legacy meta is removed: the counter continues from the canonical value.
	err = rt.reindexer->DeleteMeta(default_namespace, legacyKey);
	ASSERT_TRUE(err.ok()) << err.what();
	item = NewItem(default_namespace);
	item[idIdxName_] = idNum_ + 4;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 22);
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "22");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_TRUE(data.empty());

	// No serial meta left: the counter starts again from 1.
	std::vector<std::string> metaKeys;
	err = rt.reindexer->EnumMeta(default_namespace, metaKeys);
	ASSERT_TRUE(err.ok()) << err.what();
	for (const auto& key : metaKeys) {
		err = rt.reindexer->DeleteMeta(default_namespace, key);
		ASSERT_TRUE(err.ok()) << key << ": " << err.what();
	}
	item = NewItem(default_namespace);
	item[idIdxName_] = idNum_ + 5;
	item.SetPrecepts({"legacy_serial=serial()"});
	rt.Upsert(default_namespace, item);
	ASSERT_EQ(item["serial_idx"].Get<int64_t>(), 1);
	err = rt.reindexer->GetMeta(default_namespace, canonicalKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(data, "1");
	err = rt.reindexer->GetMeta(default_namespace, legacyKey, data);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_TRUE(data.empty());
}

TEST_F(ItemPrecepts, ReturnOfItemChange) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{updatedTimeNsecFieldName_, "", "int64", IndexOpts(), 0},
											   IndexDeclaration{serialFieldName_, "", "int64", IndexOpts(), 0}});

	Item item = NewItem(default_namespace);
	item[idIdxName_] = idNum_;

	{
		// Set precepts
		std::vector<std::string> precepts = {updatedTimeNsecFieldName_ + "=NOW(nsec)", serialFieldName_ + "=SERIAL()"};
		item.SetPrecepts(std::move(precepts));
	}

	// Check Insert
	rt.Insert(default_namespace, item);
	auto res1 = rt.ExecSQL("SELECT * FROM " + default_namespace + " WHERE " + idIdxName_ + "=" + std::to_string(idNum_));
	ASSERT_EQ(res1.Count(), 1);
	Item selectedItem(res1.begin().GetItem(false));
	checkItemsEqual(item, selectedItem);

	// Check Update
	rt.Update(default_namespace, item);
	auto res2 = rt.ExecSQL("SELECT * FROM " + default_namespace + " WHERE " + idIdxName_ + "=" + std::to_string(idNum_));
	ASSERT_EQ(res2.Count(), 1);
	selectedItem = res2.begin().GetItem(false);
	checkItemsEqual(item, selectedItem);

	// Check Delete
	rt.Delete(default_namespace, item);
	checkItemsEqual(item, selectedItem);

	// Check Upsert
	item[idIdxName_] = idNum_;
	rt.Upsert(default_namespace, item);
	auto res3 = rt.ExecSQL("SELECT * FROM " + default_namespace + " WHERE " + idIdxName_ + "=" + std::to_string(idNum_));
	ASSERT_EQ(res3.Count(), 1);
	selectedItem = res3.begin().GetItem(false);
	checkItemsEqual(item, selectedItem);
}

}  // namespace reindexer_tests
