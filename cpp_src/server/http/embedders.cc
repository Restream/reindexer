#include <chrono>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/embedding/embedding_module.h"
#include "core/embedding/model_registry.h"
#include "core/embedding/put_session.h"
#include "core/reindexer.h"
#include "dbaccess.h"
#include "net/http/router.h"
#include "responsewriter.h"
#include "server/dbmanager.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using reindexer::Error;
using reindexer::JsonBuilder;
using reindexer::embedding::ModelStatus;
using reindexer::embedding::Module;
using reindexer::embedding::PutSession;
using namespace std::string_view_literals;

// errConflict gives 409: another PUT or DELETE holds the name. Other codes map as in HttpStatus(Error).
http::HttpStatus embedderStatus(const Error& err) {
	if (err.code() == errConflict) {
		return http::HttpStatus(http::StatusConflict, err.whatStr());
	}
	return http::HttpStatus(err);
}

// Passes a streamed PUT of a model container to an upload session of the model registry.
class [[nodiscard]] EmbedderUpload final : public http::IStreamHandler {
public:
	explicit EmbedderUpload(DBAccess& dbAccess) noexcept : dbAccess_(dbAccess) {}

	http::HttpStatus Preflight(http::Context& ctx, uint64_t contentLength) override {
		auto db = dbAccess_.GetDB<kRoleOwner>(ctx);
		if (const auto err = Module::Probe(); !err.ok()) {
			return http::HttpStatus(http::StatusNotImplemented, err.whatStr());
		}
		const std::string name = reindexer::urldecode2(ctx.request->urlParams[1]);
		// Only Request-Timeout limits the body: the default write timeout of the server does not apply to an upload.
		session_ = reindexer::try_stoi(ctx.request->headers.Get("Request-Timeout"sv))
					   ? db.BeginPutEmbedder(name, contentLength)
					   : db.WithTimeout(std::chrono::milliseconds(0)).BeginPutEmbedder(name, contentLength);
		return uploadStatus(session_.Status());
	}
	http::HttpStatus OnChunk(std::span<const char> chunk) override { return uploadStatus(session_.Append(chunk)); }
	http::HttpStatus Finish() override { return uploadStatus(session_.Finish()); }
	void Abort(http::StreamAbortReason) noexcept override { session_.Abort(); }

private:
	// During an upload errNotFound comes from the module: it did not find a part of the model in the container.
	static http::HttpStatus uploadStatus(const Error& err) {
		return err.code() == errNotFound ? http::HttpStatus(http::StatusBadRequest, err.whatStr()) : embedderStatus(err);
	}

	DBAccess& dbAccess_;
	PutSession session_;
};

class [[nodiscard]] Embedders final : public IHTTPApi {
public:
	Embedders(DBAccess& dbAccess, ResponseWriter& response) noexcept : dbAccess_(dbAccess), response_(response) {}

	void Attach(http::Router& router) override {
		router.GET<Embedders, &Embedders::getEmbedders>("/api/v1/db/:db/embedders", this);
		router.PUTStream<Embedders, &Embedders::putEmbedder>("/api/v1/db/:db/embedders/:name", this);
		router.DELETE<Embedders, &Embedders::deleteEmbedder>("/api/v1/db/:db/embedders/:name", this);
	}

private:
	std::unique_ptr<http::IStreamHandler> putEmbedder(const http::Request&) { return std::make_unique<EmbedderUpload>(dbAccess_); }
	int deleteEmbedder(http::Context& ctx);
	int getEmbedders(http::Context& ctx);

	DBAccess& dbAccess_;
	ResponseWriter& response_;
};

int Embedders::deleteEmbedder(http::Context& ctx) {
	try {
		const auto err = dbAccess_.GetDB<kRoleOwner>(ctx).DeleteEmbedder(reindexer::urldecode2(ctx.request->urlParams[1]));
		return response_.JsonStatus(ctx, embedderStatus(err));
	} catch (const http::HttpStatus& status) {
		return response_.JsonStatus(ctx, status);
	}
}

int Embedders::getEmbedders(http::Context& ctx) {
	std::vector<ModelStatus> models;
	try {
		if (const auto err = dbAccess_.GetDB<kRoleDataRead>(ctx).GetEmbedders(models); !err.ok()) {
			return response_.JsonStatus(ctx, embedderStatus(err));
		}
	} catch (const http::HttpStatus& status) {
		return response_.JsonStatus(ctx, status);
	}

	auto ser = response_.MakeRestrictedWrSerializer(ctx);
	{
		JsonBuilder builder(ser);
		builder.Put("total_items", models.size());
		auto items = builder.Array("items");
		for (const auto& model : models) {
			auto item = items.Object();
			model.GetJSON(item);
		}
	}
	return ctx.JSON(http::StatusOK, ser.DetachChunk());
}

}  // namespace

ApiPtr MakeEmbeddersApi(DBAccess& dbAccess, ResponseWriter& response) { return std::make_unique<Embedders>(dbAccess, response); }

}  // namespace reindexer_server::http_api
