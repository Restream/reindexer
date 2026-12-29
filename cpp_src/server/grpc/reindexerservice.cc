#include "reindexerservice.h"

#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/item.h"
#include "core/nsselecter/joins/item_context.h"
#include "core/query/query_impl.h"
#include "core/query/sql/sql_helpers.h"
#include "core/queryresults/queryresults.h"
#include "core/reindexer.h"
#include "server/dbmanager.h"
#include "tools/clock.h"
#include "tools/logger.h"

#include <grpcpp/grpcpp.h>

#include <tuple>

namespace reindexer {
namespace grpc {
using namespace std::string_view_literals;

constexpr auto kTxNotFoundMsg = "No such transaction ID or transaction has expired"sv;

ReindexerService::ReindexerService(reindexer_server::DBManager& dbMgr, std::chrono::seconds txIdleTimeout,
								   reindexer::net::ev::dynamic_loop& loop, reindexer_server::LoggerWrapper logger)
	: Reindexer::Service(), dbMgr_(dbMgr), logger_(std::move(logger)), txRegistry_(txIdleTimeout) {
	expirationChecker_.set<ReindexerService, &ReindexerService::removeExpiredTxCb>(this);
	expirationChecker_.set(loop);
	expirationChecker_.start(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::seconds(1)).count(),
							 std::chrono::duration_cast<std::chrono::seconds>(std::chrono::seconds(1)).count());
}

Error ReindexerService::getDB(const std::string& dbName, int userRole, reindexer::Reindexer** ptr) {
	reindexer_server::AuthContext authCtx;
	Error status = dbMgr_.OpenDatabase(dbName, authCtx, false);
	if (!status.ok()) {
		return status;
	}
	reindexer::Reindexer* db = nullptr;
	status = authCtx.GetDB<reindexer_server::AuthContext::CalledFrom::GRPC>(reindexer_server::UserRole(userRole), &db);
	if (!status.ok()) {
		return status;
	}
	*ptr = db;
	return errOK;
}

::grpc::Status ReindexerService::Connect(::grpc::ServerContext* context, const ConnectRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			std::string dsn;
			if (request->login().size() && request->password().size()) {
				dsn += request->login();
				dsn += ":";
				dsn += request->password();
				dsn += "@";
			}
			dsn += request->url();
			if (dsn.size() && dsn.back() != '\\') {
				dsn += '\\';
			}
			dsn += request->dbname();

			ConnectOpts opts;
			opts.OpenNamespaces(request->connectopts().opennamespaces());
			opts.WithStorageType(StorageTypeOpt(request->connectopts().storagetype()));
			opts.DisableReplication(request->connectopts().disablereplication());
			opts.AllowNamespaceErrors(request->connectopts().allownamespaceerrors());

			assertrx(rx);
			status = rx->Connect(dsn, opts);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::CreateDatabase(::grpc::ServerContext* context, const CreateDatabaseRequest* request,
												ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		auto dbs = dbMgr_.EnumDatabases();
		for (auto& db : dbs) {
			if (db == request->dbname()) {
				response->set_code(ErrorResponse::ErrorCode(ErrorResponse_ErrorCode_errCodeParams));
				response->set_what("Database already exists");
			}
		}
		reindexer_server::AuthContext actx;
		Error status = dbMgr_.OpenDatabase(request->dbname(), actx, true);
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::OpenNamespace(::grpc::ServerContext* context, const OpenNamespaceRequest* request,
											   ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			StorageOpts opts;
			opts.Sync(request->storageoptions().sync());
			opts.Enabled(request->storageoptions().enabled());
			opts.FillCache(request->storageoptions().fillcache());
			opts.CreateIfMissing(request->storageoptions().createifmissing());
			opts.VerifyChecksums(request->storageoptions().verifychecksums());
			opts.DropOnFileFormatError(request->storageoptions().droponfileformaterror());

			assertrx(rx);
			status = rx->OpenNamespace(request->storageoptions().nsname(), opts);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::AddNamespace(::grpc::ServerContext* context, const AddNamespaceRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			NamespaceDef nsDef;
			nsDef.name = request->namespace_().name();
			nsDef.storage.Sync(request->namespace_().storageoptions().sync());
			nsDef.storage.Enabled(request->namespace_().storageoptions().enabled());
			nsDef.storage.FillCache(request->namespace_().storageoptions().fillcache());
			nsDef.storage.CreateIfMissing(request->namespace_().storageoptions().createifmissing());
			nsDef.storage.VerifyChecksums(request->namespace_().storageoptions().verifychecksums());
			nsDef.storage.DropOnFileFormatError(request->namespace_().storageoptions().droponfileformaterror());
			for (int i = 0; i < request->namespace_().indexesdefinitions().size(); ++i) {
				Index index = request->namespace_().indexesdefinitions(i);
				IndexOpts opts;
				opts.PK(index.options().ispk());
				opts.Array(index.options().isarray());
				opts.Dense(index.options().isdense());
				opts.Sparse(index.options().issparse());
				opts.SetConfig(IndexDef::DetermineIndexType(index.name(), index.indextype(), index.fieldtype()), index.options().config());
				std::ignore = opts.RTreeType(static_cast<IndexOpts::RTreeIndexType>(index.options().rtreetype()));
				std::ignore = opts.SetCollateMode(CollateMode(index.options().collatemode()));
				JsonPaths jsonPaths;
				jsonPaths.reserve(index.jsonpaths().size());
				for (int j = 0; j < index.jsonpaths().size(); ++j) {
					jsonPaths.emplace_back(index.jsonpaths(j));
				}
				nsDef.indexes.emplace_back(index.name(), std::move(jsonPaths), index.indextype(), index.fieldtype(), std::move(opts),
										   index.expireafter(), index.options().indexingcondition());
			}
			assertrx(rx);
			status = rx->AddNamespace(nsDef);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::CloseNamespace(::grpc::ServerContext* context, const CloseNamespaceRequest* request,
												ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->CloseNamespace(request->nsname());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::DropNamespace(::grpc::ServerContext* context, const DropNamespaceRequest* request,
											   ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->DropNamespace(request->nsname());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::TruncateNamespace(::grpc::ServerContext* context, const TruncateNamespaceRequest* request,
												   ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->TruncateNamespace(request->nsname());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

static IndexDef toIndexDef(const Index& src) {
	IndexOpts opts;
	opts.PK(src.options().ispk());
	opts.Array(src.options().isarray());
	opts.Dense(src.options().isdense());
	opts.Sparse(src.options().issparse());
	std::ignore = opts.RTreeType(static_cast<IndexOpts::RTreeIndexType>(src.options().rtreetype()));
	if (src.options().sortorderstable().empty()) {
		std::ignore = opts.SetCollateMode(CollateMode(src.options().collatemode()));
	} else {
		opts.collateOpts_ = CollateOpts(src.options().sortorderstable());
	}
	const auto indexType = IndexDef::DetermineIndexType(src.name(), src.indextype(), src.fieldtype());
	opts.SetConfig(indexType, src.options().config());
	JsonPaths jsonPaths;
	jsonPaths.reserve(src.jsonpaths().size());
	for (const std::string& jsonPath : src.jsonpaths()) {
		jsonPaths.emplace_back(jsonPath);
	}
	return IndexDef{src.name(),
					std::move(jsonPaths),
					src.indextype(),
					src.fieldtype(),
					std::move(opts),
					src.expireafter(),
					src.options().indexingcondition()};
}

::grpc::Status ReindexerService::AddIndex(::grpc::ServerContext* context, const AddIndexRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			IndexDef indexDef(toIndexDef(request->definition()));
			status = rx->AddIndex(request->nsname(), indexDef);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::UpdateIndex(::grpc::ServerContext* context, const UpdateIndexRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			IndexDef indexDef(toIndexDef(request->definition()));
			status = rx->UpdateIndex(request->nsname(), indexDef);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::DropIndex(::grpc::ServerContext* context, const DropIndexRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			IndexDef indexDef(toIndexDef(request->definition()));
			status = rx->DropIndex(request->nsname(), indexDef);
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::SetSchema(::grpc::ServerContext* context, const SetSchemaRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDBAdmin, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->SetSchema(request->schemadefinitionrequest().nsname(), request->schemadefinitionrequest().jsondata());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::GetProtobufSchema(::grpc::ServerContext* context, const GetProtobufSchemaRequest* request,
												   ProtobufSchemaResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		ErrorResponse* responseCode = response->errorresponse().New();
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataRead, &rx);
		if (status.ok()) {
			std::vector<std::string> nses;
			for (const std::string& ns : request->namespaces()) {
				nses.emplace_back(ns);
			}
			WrSerializer ser;
			assertrx(rx);
			status = rx->GetProtobufSchema(ser, nses);
			if (status.ok()) {
				std::string_view proto = ser.Slice();
				response->set_proto(proto.data(), proto.length());
			}
		}
		responseCode->set_code(ErrorResponse::ErrorCode(status.code()));
		responseCode->set_what(status.whatStr());
		response->set_allocated_errorresponse(responseCode);
		return status;
	});
}

::grpc::Status ReindexerService::EnumNamespaces(::grpc::ServerContext* context, const EnumNamespacesRequest* request,
												EnumNamespacesResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		ErrorResponse* responseCode = response->errorresponse().New();
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataRead, &rx);
		if (status.ok()) {
			EnumNamespacesOpts opts;
			const bool onlyNames = request->options().onlynames();
			opts.OnlyNames(onlyNames);
			opts.HideSystem(request->options().hidesystems());
			opts.WithClosed(request->options().withclosed());
			opts.WithFilter(request->options().filter());

			std::vector<NamespaceDef> nsDefs;
			assertrx(rx);
			status = rx->EnumNamespaces(nsDefs, opts);
			if (status.ok()) {
				for (const NamespaceDef& src : nsDefs) {
					Namespace* nsdef = response->add_namespacesdefinitions();
					nsdef->set_name(src.name);

					if (!onlyNames) {
						StorageOptions* storageOpts = nsdef->storageoptions().New();
						storageOpts->set_enabled(src.storage.IsEnabled());
						storageOpts->set_droponfileformaterror(src.storage.IsDropOnFileFormatError());
						storageOpts->set_createifmissing(src.storage.IsCreateIfMissing());
						storageOpts->set_verifychecksums(src.storage.IsVerifyChecksums());
						storageOpts->set_fillcache(src.storage.IsFillCache());
						storageOpts->set_sync(src.storage.IsSync());
						nsdef->set_allocated_storageoptions(storageOpts);

						for (const IndexDef& index : src.indexes) {
							Index* indexDef = nsdef->add_indexesdefinitions();
							indexDef->set_name(index.Name());
							indexDef->set_fieldtype(index.FieldType());
							indexDef->set_indextype(index.IndexTypeStr());
							indexDef->set_expireafter(index.ExpireAfter());
							for (const std::string& jsonPath : index.JsonPaths()) {
								indexDef->add_jsonpaths(jsonPath);
							}

							IndexOptions* indexOpts = indexDef->options().New();
							indexOpts->set_ispk(*index.Opts().IsPK());
							indexOpts->set_config(index.Opts().Config());
							indexOpts->set_indexingcondition(index.IndexingCondition());
							indexOpts->set_isarray(*index.Opts().IsArray());
							indexOpts->set_isdense(*index.Opts().IsDense());
							indexOpts->set_issparse(*index.Opts().IsSparse());
							indexOpts->set_collatemode(IndexOptions::CollateMode(index.Opts().GetCollateMode()));
							indexOpts->set_rtreetype(static_cast<reindexer::grpc::IndexOptions_RTreeType>(index.Opts().RTreeType()));
							indexDef->set_allocated_options(indexOpts);
						}
					}
				}
			}
		}
		responseCode->set_code(ErrorResponse::ErrorCode(status.code()));
		responseCode->set_what(status.whatStr());
		response->set_allocated_errorresponse(responseCode);
		return status;
	});
}

::grpc::Status ReindexerService::EnumDatabases(::grpc::ServerContext* context, const EnumDatabasesRequest*,
											   EnumDatabasesResponse* response) {
	return handleRequest(context, {}, __func__, [&]() -> RequestResult {
		std::vector<std::string> dbNames = dbMgr_.EnumDatabases();
		for (const std::string& dbName : dbNames) {
			*(response->add_names()) = dbName;
		}
		return ::grpc::Status::OK;
	});
}

::grpc::Status ReindexerService::ModifyItem(::grpc::ServerContext* context,
											::grpc::ServerReaderWriter<ErrorResponse, ModifyItemRequest>* stream) {
	return handleRequest(context, {}, __func__, [&]() -> RequestResult {
		Error status;
		ErrorResponse response;
		ModifyItemRequest itemRequest;
		while (stream->Read(&itemRequest)) {
			std::string_view data(itemRequest.data().data(), itemRequest.data().length());
			if (data.empty()) {
				status = Error(errParams, "Item could not be empty");
				break;
			}

			reindexer::Reindexer* rx = nullptr;
			status = getDB(itemRequest.dbname(), reindexer_server::kRoleDataWrite, &rx);
			if (!status.ok()) {
				break;
			}

			assertrx(rx);
			Item item = rx->NewItem(itemRequest.nsname());
			if (!item.Status().ok()) {
				status = item.Status();
				break;
			}

			switch (itemRequest.encodingtype()) {
				case EncodingType::CJSON:
					status = item.FromCJSON(data);
					break;
				case EncodingType::JSON:
					status = item.FromJSON(data);
					break;
				case EncodingType::MSGPACK: {
					size_t offset = 0;
					status = item.FromMsgPack(data, offset);
					break;
				}
				case EncodingType::PROTOBUF:
					status = item.FromProtobuf(data);
					break;
				case EncodingType_INT_MAX_SENTINEL_DO_NOT_USE_:
				case EncodingType_INT_MIN_SENTINEL_DO_NOT_USE_:
				default:
					return ::grpc::Status(::grpc::INVALID_ARGUMENT, "Unsupported encoding type");
			}
			if (!status.ok()) {
				break;
			}
			switch (itemRequest.mode()) {
				case ModifyMode::UPDATE:
					status = rx->Update(itemRequest.nsname(), item);
					break;
				case ModifyMode::INSERT:
					status = rx->Insert(itemRequest.nsname(), item);
					break;
				case ModifyMode::UPSERT:
					status = rx->Upsert(itemRequest.nsname(), item);
					break;
				case ModifyMode::DELETE:
					status = rx->Delete(itemRequest.nsname(), item);
					break;
				case ModifyMode_INT_MIN_SENTINEL_DO_NOT_USE_:
				case ModifyMode_INT_MAX_SENTINEL_DO_NOT_USE_:
				default:
					break;
			}
			if (!status.ok()) {
				break;
			}
			response.set_code(ErrorResponse::ErrorCode(status.code()));
			response.set_what(status.whatStr());
			stream->Write(response);
		}
		if (status.ok()) {
			return status;
		} else {
			response.set_code(ErrorResponse::ErrorCode(status.code()));
			response.set_what(status.whatStr());
			stream->Write(response);
			return RequestResult{status, ::grpc::Status::CANCELLED};
		}
	});
}

void ReindexerService::packPayloadTypes(WrSerializer& wrser, const reindexer::QueryResults& qr) {
	const auto nsCount = qr.GetNamespacesCount();
	wrser.PutVarUint(nsCount);
	for (size_t i = 0; i < nsCount; ++i) {
		wrser.PutVarUint(i);
		const auto t = qr.GetPayloadType(int(i));
		const auto m = qr.GetTagsMatcher(int(i));
		wrser.PutVString(t.Name());

		wrser.PutVarUint(m.stateToken());
		wrser.PutVarUint(m.version());
		m.serialize(wrser);
		t->serialize(wrser);
	}
}

template <typename ItT>
Error ReindexerService::packCJSONItemParams(WrSerializer& wrser, ItT& it, const OutputFlags& opts) {
	ItemRef itemRef = it.GetItemRef();
	if (opts.withnsid()) {
		wrser.PutVarUint(itemRef.Nsid());
	}
	if (opts.withitemid()) {
		wrser.PutVarUint(itemRef.Id().ToNumber());
		wrser.PutVarUint(int64_t(itemRef.Value().GetLSN()));
	}
	if (opts.withrank()) {
		wrser.PutRank(it.IsRanked() ? it.GetItemRefRanked().Rank() : RankT{});
	}
	return it.GetCJSON(wrser);
}

template <typename ItT>
Error ReindexerService::packCJSONItem(WrSerializer& wrser, ItT& item, const OutputFlags& opts) {
	Error status{packCJSONItemParams(wrser, item, opts)};
	if (!status.ok()) {
		return status;
	}

	auto joinContext{item.GetJoinedContext()};
	auto& joinIt{joinContext.iterator};
	const auto joinedItemsCount{joinIt.GetItemsCount()};
	if (opts.withjoineditems() && joinedItemsCount > 0) {
		wrser.PutVarUint(joinedItemsCount > 0 ? joinIt.GetFieldsCount() : 0);
		if (joinedItemsCount == 0) {
			return errOK;
		}

		for (auto fieldIt = joinIt.Begin(); fieldIt != joinIt.End(); ++fieldIt) {
			const auto itemsCount{fieldIt.ItemsCount()};
			wrser.PutVarUint(itemsCount);
			if (itemsCount == 0) {
				continue;
			}

			for (auto it : fieldIt.ToQueryResults(joinContext)) {
				status = packCJSONItem(wrser, it, opts);
				if (!status.ok()) {
					return status;
				}
			}
		}
	}

	return errOK;
}

Error ReindexerService::buildItems(WrSerializer& wrser, reindexer::QueryResults& qr, const OutputFlags& opts) {
	using namespace std::string_view_literals;
	Error status;
	switch (opts.encodingtype()) {
		case EncodingType::JSON: {
			JsonBuilder builder(wrser, ObjType::TypeObject);
			if (qr.Count() > 0) {
				JsonBuilder array = builder.Array("items"sv);
				for (auto& item : qr) {
					array.Raw(""sv);
					status = item.GetJSON(wrser, false);
					if (!status.ok()) {
						return status;
					}
				}
			}
			if (qr.GetAggregationResults().size() > 0) {
				status = buildAggregation(builder, wrser, qr, opts);
				if (!status.ok()) {
					return status;
				}
			}
			break;
		}
		case EncodingType::MSGPACK: {
			int fields = 0;
			bool withItems = (qr.Count() > 0);
			if (withItems) {
				++fields;
			}
			bool withAggregation = (qr.GetAggregationResults().size() > 0);
			if (withAggregation) {
				++fields;
			}
			MsgPackBuilder builder(wrser, ObjType::TypeObject, fields);
			if (withItems) {
				MsgPackBuilder array = builder.Array("items"sv, qr.Count());
				for (auto& item : qr) {
					status = item.GetMsgPack(wrser, false);
					if (!status.ok()) {
						return status;
					}
				}
			}
			if (withAggregation) {
				status = buildAggregation(builder, wrser, qr, opts);
				if (!status.ok()) {
					return status;
				}
			}
			break;
		}
		case EncodingType::PROTOBUF: {
			for (auto& it : qr) {
				status = it.GetProtobuf(wrser);
				if (!status.ok()) {
					return status;
				}
			}
			break;
		}
		case EncodingType::CJSON: {
			if (qr.Count() > 0) {
				packPayloadTypes(wrser, qr);
			}
			for (auto& item : qr) {
				status = packCJSONItem(wrser, item, opts);
				if (!status.ok()) {
					return status;
				}
			}
			break;
		}
		case EncodingType_INT_MAX_SENTINEL_DO_NOT_USE_:
		case EncodingType_INT_MIN_SENTINEL_DO_NOT_USE_:
		default:
			return Error(errParams, "Unsupported encoding type");
	}
	return status;
}

template <typename Builder>
Error ReindexerService::buildAggregation(Builder& builder, WrSerializer& wrser, reindexer::QueryResults& qr, const OutputFlags& opts) {
	using namespace std::string_view_literals;
	switch (opts.encodingtype()) {
		case EncodingType::JSON: {
			auto array = builder.Array("aggregations"sv);
			for (size_t i = 0, size = qr.GetAggregationResults().size(); i < size; ++i) {
				array.Raw(""sv);
				(qr.GetAggregationResults())[i].GetJSON(wrser);
			}
			break;
		}
		case EncodingType::MSGPACK: {
			auto array = builder.Array("aggregations"sv, qr.Count());
			for (size_t i = 0, size = qr.GetAggregationResults().size(); i < size; ++i) {
				(qr.GetAggregationResults())[i].GetMsgPack(wrser);
			}
			break;
		}
		case EncodingType::CJSON:
		case EncodingType::PROTOBUF:
		case EncodingType_INT_MAX_SENTINEL_DO_NOT_USE_:
		case EncodingType_INT_MIN_SENTINEL_DO_NOT_USE_:
		default:
			return Error(errParams, "Unsupported encoding type"sv);
	}
	return {};
}

::grpc::Status ReindexerService::buildQueryResults(reindexer::QueryResults& qr, ::grpc::ServerWriter<QueryResultsResponse>* writer,
												   const OutputFlags& flags) {
	WrSerializer wrser;
	QueryResultsResponse response;
	Error status = buildItems(wrser, qr, flags);
	if (status.ok()) {
		response.set_data(std::string(wrser.Slice().data(), wrser.Slice().length()));
		QueryResultsResponse::QueryResultsOptions* opts = response.options().New();
		opts->set_cacheenabled(qr.IsCacheEnabled() && !qr.IsWALQuery() && !qr.HaveShardIDs());
		if (!qr.GetExplainResults().empty()) {
			opts->set_explain(qr.GetExplainResults());
		}
		opts->set_totalitems(qr.Count());
		opts->set_querytotalitems(qr.TotalCount());
		response.set_allocated_options(opts);
	}
	ErrorResponse* responseCode = response.errorresponse().New();
	responseCode->set_code(ErrorResponse::ErrorCode(status.code()));
	responseCode->set_what(status.whatStr());
	response.set_allocated_errorresponse(responseCode);
	writer->Write(response);
	return status.ok() ? ::grpc::Status::OK : ::grpc::Status::CANCELLED;
}

Error ReindexerService::executeQuery(const std::string& dbName, const Query& query, QueryType type, reindexer::QueryResults& qr) {
	Error status;
	reindexer::Query q;
	switch (query.encodingtype()) {
		case EncodingType::JSON:
			try {
				q = reindexer::Query::FromJSON(query.data());
			} catch (reindexer::Error& err) {
				status = std::move(err);
			}
			break;
		case EncodingType::MSGPACK:
			// TODO: merge from appropriate MR
			return Error(errLogic, "MSGPACK is not yet supported for Query");
		case EncodingType::CJSON:
		case EncodingType::PROTOBUF:
		case EncodingType_INT_MAX_SENTINEL_DO_NOT_USE_:
		case EncodingType_INT_MIN_SENTINEL_DO_NOT_USE_:
		default:
			return Error(errParams, "Unsupported encoding type");
	}
	if (status.ok()) {
		reindexer::Reindexer* rx = nullptr;
		status = getDB(dbName, type == QueryType::QuerySelect ? reindexer_server::kRoleDataRead : reindexer_server::kRoleDataWrite, &rx);
		if (status.ok()) {
			assertrx(rx);
			switch (type) {
				case QueryType::QuerySelect:
					status = rx->Select(q, qr);
					break;
				case QueryType::QueryUpdate:
					status = rx->Update(q, qr);
					break;
				case QueryType::QueryDelete:
					status = rx->Delete(q, qr);
					break;
				case QueryType::QueryTruncate:
				default:
					return Error(errParams, "Unsupported type of query");
			}
		}
	}
	return status;
}

::grpc::Status ReindexerService::ExecSql(::grpc::ServerContext* context, const SqlRequest* request,
										 ::grpc::ServerWriter<QueryResultsResponse>* writer) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::QueryResults qr;
		Error status = execSqlQueryByType(qr, *request);
		if (status.ok()) {
			return buildQueryResults(qr, writer, request->flags());
		}
		QueryResultsResponse response;
		ErrorResponse* errResponse = response.errorresponse().New();
		errResponse->set_code(ErrorResponse::ErrorCode(status.code()));
		errResponse->set_what(status.whatStr());
		response.set_allocated_errorresponse(errResponse);
		writer->Write(response);
		return RequestResult{status, ::grpc::Status::CANCELLED};
	});
}

::grpc::Status ReindexerService::Select(::grpc::ServerContext* context, const SelectRequest* request,
										::grpc::ServerWriter<QueryResultsResponse>* writer) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::QueryResults qr;
		Error status = executeQuery(request->dbname(), request->query(), QueryType::QuerySelect, qr);
		if (status.ok()) {
			return buildQueryResults(qr, writer, request->flags());
		} else {
			QueryResultsResponse response;
			ErrorResponse* errResponse = response.errorresponse().New();
			errResponse->set_code(ErrorResponse::ErrorCode(status.code()));
			errResponse->set_what(status.whatStr());
			response.set_allocated_errorresponse(errResponse);
			writer->Write(response);
			return RequestResult{status, ::grpc::Status::CANCELLED};
		}
	});
}

::grpc::Status ReindexerService::Update(::grpc::ServerContext* context, const UpdateRequest* request,
										::grpc::ServerWriter<QueryResultsResponse>* writer) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::QueryResults qr;
		Error status = executeQuery(request->dbname(), request->query(), QueryType::QueryUpdate, qr);
		if (status.ok()) {
			return buildQueryResults(qr, writer, request->flags());
		} else {
			QueryResultsResponse response;
			ErrorResponse* errResponse = response.errorresponse().New();
			errResponse->set_code(ErrorResponse::ErrorCode(status.code()));
			errResponse->set_what(status.whatStr());
			response.set_allocated_errorresponse(errResponse);
			writer->Write(response);
			return RequestResult{status, ::grpc::Status::CANCELLED};
		}
	});
}

::grpc::Status ReindexerService::Delete(::grpc::ServerContext* context, const DeleteRequest* request,
										::grpc::ServerWriter<QueryResultsResponse>* writer) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::QueryResults qr;
		Error status = executeQuery(request->dbname(), request->query(), QueryType::QueryDelete, qr);
		if (status.ok()) {
			return buildQueryResults(qr, writer, request->flags());
		} else {
			QueryResultsResponse response;
			ErrorResponse* errResponse = response.errorresponse().New();
			errResponse->set_code(ErrorResponse::ErrorCode(status.code()));
			errResponse->set_what(status.whatStr());
			response.set_allocated_errorresponse(errResponse);
			writer->Write(response);
			return RequestResult{status, ::grpc::Status::CANCELLED};
		}
	});
}

::grpc::Status ReindexerService::GetMeta(::grpc::ServerContext* context, const GetMetaRequest* request, MetadataResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataRead, &rx);
		if (status.ok()) {
			std::string data;
			assertrx(rx);
			status = rx->GetMeta(request->metadata().nsname(), request->metadata().key(), data);
			if (status.ok()) {
				response->set_metadata(data);
			}
		}
		ErrorResponse* errResponse = response->errorresponse().New();
		errResponse->set_code(ErrorResponse::ErrorCode(status.code()));
		errResponse->set_what(status.whatStr());
		response->set_allocated_errorresponse(errResponse);
		return status;
	});
}

::grpc::Status ReindexerService::PutMeta(::grpc::ServerContext* context, const PutMetaRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataWrite, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->PutMeta(request->metadata().nsname(), request->metadata().key(), request->metadata().value());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::EnumMeta(::grpc::ServerContext* context, const EnumMetaRequest* request, MetadataKeysResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataRead, &rx);
		if (status.ok()) {
			std::vector<std::string> keys;
			assertrx(rx);
			status = rx->EnumMeta(request->nsname(), keys);
			if (status.ok()) {
				for (const std::string& key : keys) {
					*(response->add_keys()) = key;
				}
			}
		}
		ErrorResponse* retStatus = response->errorresponse().New();
		retStatus->set_code(ErrorResponse::ErrorCode(status.code()));
		retStatus->set_what(status.whatStr());
		response->set_allocated_errorresponse(retStatus);
		return status;
	});
}

::grpc::Status ReindexerService::DeleteMeta(::grpc::ServerContext* context, const DeleteMetaRequest* request, ErrorResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataWrite, &rx);
		if (status.ok()) {
			assertrx(rx);
			status = rx->DeleteMeta(request->metadata().nsname(), request->metadata().key());
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::BeginTransaction(::grpc::ServerContext* context, const BeginTransactionRequest* request,
												  TransactionIdResponse* response) {
	return handleRequest(context, request->dbname(), __func__, [&]() -> RequestResult {
		reindexer::Reindexer* rx = nullptr;
		Error status = getDB(request->dbname(), reindexer_server::kRoleDataWrite, &rx);
		if (status.ok()) {
			assertrx(rx);
			reindexer::Transaction tr = rx->NewTransaction(request->nsname());
			status = tr.Status();
			if (status.ok()) {
				TxRegistry::TxData txData;
				txData.dbName = request->dbname();
				txData.nsName = request->nsname();
				txData.tx = std::make_shared<Transaction>(std::move(tr));
				response->set_id(txRegistry_.Add(std::move(txData), steady_clock_w::now_coarse()));
			}
		}
		ErrorResponse* retStatus = response->status().New();
		retStatus->set_code(ErrorResponse::ErrorCode(status.code()));
		retStatus->set_what(status.whatStr());
		response->set_allocated_status(retStatus);
		return status;
	});
}

ReindexerService::TxGuard::TxGuard(TxRegistry& registry, uint64_t id, TxRegistry::TxData data) noexcept
	: registry_(&registry), id_(id), data_(std::move(data)) {}

ReindexerService::TxGuard::TxGuard(TxGuard&& o) noexcept : registry_(o.registry_), id_(o.id_), data_(std::move(o.data_)) {
	o.registry_ = nullptr;
}

ReindexerService::TxGuard& ReindexerService::TxGuard::operator=(TxGuard&& o) noexcept {
	if (this != &o) {
		Release();
		registry_ = o.registry_;
		id_ = o.id_;
		data_ = std::move(o.data_);
		o.registry_ = nullptr;
	}
	return *this;
}

void ReindexerService::TxGuard::Release() {
	if (registry_) {
		registry_->Release(id_, steady_clock_w::now_coarse());
		registry_ = nullptr;
	}
}

void ReindexerService::removeExpiredTxCb(reindexer::net::ev::periodic&, int) {
	for (auto& [id, txData] : txRegistry_.ExtractExpired(steady_clock_w::now_coarse())) {
		auto ctx = reindexer_server::MakeSystemAuthContext();
		auto status = dbMgr_.OpenDatabase(txData.dbName, ctx, false);
		if (status.ok()) {
			reindexer::Reindexer* db = nullptr;
			status = ctx.GetDB<reindexer_server::AuthContext::CalledFrom::GRPC>(reindexer_server::kRoleSystem, &db);
			if (db && status.ok()) {
				std::ignore = db->RollBackTransaction(*txData.tx);
			}
		}
		logFmt(LogWarning, "GRPC transaction with id '{}' has expired", id);
	}
}

Error ReindexerService::getTx(uint64_t id, TxGuard& tx) {
	auto txData = txRegistry_.Acquire(id);
	if (!txData) {
		return Error(errParams, kTxNotFoundMsg);
	}
	tx = TxGuard(txRegistry_, id, std::move(*txData));
	return errOK;
}

::grpc::Status ReindexerService::AddTxItem(::grpc::ServerContext* context,
										   ::grpc::ServerReaderWriter<ErrorResponse, AddTxItemRequest>* stream) {
	std::string dbNameStorage;
	std::string_view dbName;
	return handleRequest(context, dbName, __func__, [&]() -> RequestResult {
		Error status;
		ErrorResponse response;
		AddTxItemRequest request;
		while (stream->Read(&request)) {
			TxGuard tx;
			status = getTx(request.id(), tx);
			if (!status.ok()) {
				break;
			}
			dbNameStorage = tx.dbName();
			dbName = dbNameStorage;

			reindexer::Reindexer* rx = nullptr;
			status = getDB(tx.dbName(), reindexer_server::kRoleDataWrite, &rx);
			if (!status.ok()) {
				break;
			}

			assertrx(rx);
			Item item = rx->NewItem(tx.nsName());
			if (!item.Status().ok()) {
				status = item.Status();
				break;
			}

			switch (request.encodingtype()) {
				case EncodingType::CJSON:
					status = item.FromCJSON(request.data());
					break;
				case EncodingType::JSON:
					status = item.FromJSON(request.data());
					break;
				case EncodingType::MSGPACK: {
					size_t offset = 0;
					status = item.FromMsgPack(request.data(), offset);
					break;
				}
				case EncodingType::PROTOBUF:
					status = item.FromProtobuf(request.data());
					break;
				case EncodingType_INT_MAX_SENTINEL_DO_NOT_USE_:
				case EncodingType_INT_MIN_SENTINEL_DO_NOT_USE_:
				default:
					return ::grpc::Status(::grpc::INVALID_ARGUMENT, "Unsupported encoding type");
			}
			if (!status.ok()) {
				break;
			}
			switch (request.mode()) {
				case ModifyMode::UPDATE:
					status = tx.tx()->Update(std::move(item));
					break;
				case ModifyMode::INSERT:
					status = tx.tx()->Insert(std::move(item));
					break;
				case ModifyMode::UPSERT:
					status = tx.tx()->Upsert(std::move(item));
					break;
				case ModifyMode::DELETE:
					status = tx.tx()->Delete(std::move(item));
					break;
				case ModifyMode_INT_MAX_SENTINEL_DO_NOT_USE_:
				case ModifyMode_INT_MIN_SENTINEL_DO_NOT_USE_:
				default:
					break;
			}
			if (!status.ok()) {
				break;
			}
			tx.Release();
			response.set_code(ErrorResponse::ErrorCode(status.code()));
			response.set_what(status.whatStr());
			stream->Write(response);
		}
		if (status.ok()) {
			return status;
		} else {
			response.set_code(ErrorResponse::ErrorCode(status.code()));
			response.set_what(status.whatStr());
			stream->Write(response);
			return RequestResult{status, ::grpc::Status::CANCELLED};
		}
	});
}

::grpc::Status ReindexerService::CommitTransaction(::grpc::ServerContext* context, const CommitTransactionRequest* request,
												   ErrorResponse* response) {
	TxGuard tx;
	std::string_view dbName;
	return handleRequest(context, dbName, __func__, [&]() -> RequestResult {
		Error status = getTx(request->id(), tx);
		if (status.ok()) {
			dbName = tx.dbName();
			reindexer::Reindexer* rx = nullptr;
			status = getDB(tx.dbName(), reindexer_server::kRoleDataWrite, &rx);
			if (status.ok()) {
				if (txRegistry_.Remove(request->id())) {
					reindexer::QueryResults qr;
					assertrx(rx);
					status = rx->CommitTransaction(*tx.tx(), qr);
				} else {
					status = Error(errParams, kTxNotFoundMsg);
				}
			}
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

::grpc::Status ReindexerService::RollbackTransaction(::grpc::ServerContext* context, const RollbackTransactionRequest* request,
													 ErrorResponse* response) {
	TxGuard tx;
	std::string_view dbName;
	return handleRequest(context, dbName, __func__, [&]() -> RequestResult {
		Error status = getTx(request->id(), tx);
		if (status.ok()) {
			dbName = tx.dbName();
			reindexer::Reindexer* rx = nullptr;
			status = getDB(tx.dbName(), reindexer_server::kRoleDataWrite, &rx);
			if (status.ok()) {
				if (txRegistry_.Remove(request->id())) {
					assertrx(rx);
					status = rx->RollBackTransaction(*tx.tx());
				} else {
					status = Error(errParams, kTxNotFoundMsg);
				}
			}
		}
		response->set_code(ErrorResponse::ErrorCode(status.code()));
		response->set_what(status.whatStr());
		return status;
	});
}

Error ReindexerService::execSqlQueryByType(QueryResults& res, const SqlRequest& request) {
	try {
		reindexer_server::UserRole requiredRole;
		auto q = reindexer::Query::FromSQL(request.sql());
		QueryImpl qImpl = Impl(q);
		ApplySqlModifyDefaults(*qImpl);
		switch (qImpl.Type()) {
			case QuerySelect: {
				requiredRole = reindexer_server::kRoleDataRead;
				break;
			}
			case QueryDelete:
			case QueryUpdate: {
				requiredRole = reindexer_server::kRoleDataWrite;
				break;
			}
			case QueryTruncate: {
				requiredRole = reindexer_server::kRoleDBAdmin;
				break;
			}
			default:
				return Error(errParams, "unknown query type %d", int(qImpl.Type()));
		}
		reindexer::Reindexer* rx = nullptr;
		auto err = getDB(request.dbname(), requiredRole, &rx);
		if (!err.ok()) {
			return err;
		}

		switch (qImpl.Type()) {
			case QuerySelect: {
				return rx->Select(q, res);
			}
			case QueryDelete:
			case QueryUpdate: {
				return (qImpl.Type() == QueryDelete) ? rx->Delete(q, res) : rx->Update(q, res);
			}
			case QueryTruncate: {
				return rx->TruncateNamespace(qImpl.NsName());
			}
			default:
				return Error(errParams, "unknown query type %d", int(qImpl.Type()));
		}
	} catch (Error& e) {
		return e;
	}
}

::grpc::Status ReindexerService::log(::grpc::ServerContext* context, std::string_view method, std::string_view dbName,
									 const RequestResult& result) const {
	if (result.err.ok()) {
		return log(context, method, dbName, result.grpcStatus);
	}
	if (!logger_.should_log(spdlog::level::err)) {
		return result.grpcStatus;
	}
	const auto peer{context ? context->peer() : std::string{"-"}};
	WrSerializer ser;
	ser << "p='grpc' c='" << peer << "' db='" << (dbName.empty() ? "-"sv : dbName) << "' " << method << " -> " << result.err.whatStr();
	logger_.error(ser.Slice());
	return result.grpcStatus;
}

::grpc::Status ReindexerService::log(::grpc::ServerContext* context, std::string_view method, std::string_view dbName,
									 const ::grpc::Status& grpcStatus) const {
	const bool isOk{grpcStatus.ok()};
	const auto level{isOk ? spdlog::level::info : spdlog::level::err};
	if (!logger_.should_log(level)) {
		return grpcStatus;
	}
	const auto peer{context ? context->peer() : std::string{"-"}};
	const std::string statusMessage{isOk ? std::string{} : grpcStatus.error_message()};
	WrSerializer ser;
	ser << "p='grpc' c='" << peer << "' db='" << (dbName.empty() ? "-"sv : dbName) << "' " << method << " -> ";
	if (isOk) {
		ser << "OK"sv;
	} else if (!statusMessage.empty()) {
		ser << statusMessage;
	} else {
		ser << int(grpcStatus.error_code());
	}
	if (level == spdlog::level::info) {
		logger_.info(ser.Slice());
	} else {
		logger_.error(ser.Slice());
	}
	return grpcStatus;
}

}  // namespace grpc
}  // namespace reindexer

struct [[nodiscard]] grpc_data {
	std::unique_ptr<reindexer::grpc::ReindexerService> service_;
	std::unique_ptr<::grpc::Server> grpcServer_;
};

extern "C" void* start_reindexer_grpc(reindexer_server::DBManager& dbMgr, std::chrono::seconds txIdleTimeout,
									  reindexer::net::ev::dynamic_loop& loop, const std::string& address,
									  reindexer_server::LoggerWrapper logger) {
	auto data = new grpc_data();

	data->service_.reset(new reindexer::grpc::ReindexerService(dbMgr, txIdleTimeout, loop, std::move(logger)));
	::grpc::ServerBuilder builder;
	builder.AddListeningPort(address, ::grpc::InsecureServerCredentials());
	builder.RegisterService(data->service_.get());
	data->grpcServer_ = builder.BuildAndStart();
	if (!data->grpcServer_) {
		throw reindexer::Error(errLogic, "Unable to create GRPC server. Check logs for details");
	}
	return data;
}

extern "C" void stop_reindexer_grpc(void* pdata) {
	auto data = reinterpret_cast<grpc_data*>(pdata);
	logFmt(LogTrace, "Stopping GRPC server...");
	data->grpcServer_->Shutdown();
	logFmt(LogTrace, "Deleting RX GRPC service...");
	data->service_.reset();
	logFmt(LogTrace, "Deleting GRPC server...");
	data->grpcServer_.reset();
	logFmt(LogTrace, "GRPC final cleanup...");
	delete data;
	logFmt(LogTrace, "GRPC shutdown completed");
}
