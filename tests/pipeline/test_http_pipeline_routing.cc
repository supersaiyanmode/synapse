/**
 * @file test_http_pipeline_routing.cc
 * @brief In-depth tests for HTTP-based pipeline routing components.
 *
 * Common Setup:
 * - HTTP-based Multiplexer:
 *   - Route<GET_USER, GetUserHandler> and Route<POST_DATA, PostDataHandler>.
 *   - Extractor: HTTPExtractor (routes based on URI path "/user" or "/data").
 *   - Reattacher: HTTPReattacher (adds x-route header to the response).
 *   - ErrorGenerator: HTTPErrorGenerator (returns 404 Not Found).
 */

#include <gtest/gtest.h>
#include <synapse/http.h>
#define private public
#include <synapse/middlewares/router.h>
#include <synapse/pipeline.h>
#undef private

#include <string>
#include <vector>

namespace synapse {
namespace {

struct HTTPContext {
  std::string api_key;
  bool authorized = false;
};

enum class HTTPRouteKey { GET_USER = 1, POST_DATA = 2 };

class GetUserPipeline
    : public PipelineHandler<GetUserPipeline, HTTPContext, HTTPResponse> {
 public:
  GetUserPipeline(HTTPContext* ctx,
                  std::function<void(uint64_t, HTTPResponse)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t, HTTPRequest req, Respond respond) {
    HTTPResponse res;
    res.status_code = 200;
    res.body = std::string("User: Alice");
    respond(std::move(res));
  }
};

class PostDataPipeline
    : public PipelineHandler<PostDataPipeline, HTTPContext, HTTPResponse> {
 public:
  PostDataPipeline(HTTPContext* ctx,
                   std::function<void(uint64_t, HTTPResponse)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t, HTTPRequest req, Respond respond) {
    HTTPResponse res;
    res.status_code = 201;
    res.body = std::string("Data Created");
    respond(std::move(res));
  }
};

struct HTTPExtractor {
  static std::pair<HTTPRouteKey, HTTPRequest> extract(HTTPRequest req) {
    if (req.request_uri == "/user") {
      return {HTTPRouteKey::GET_USER, std::move(req)};
    } else if (req.request_uri == "/data") {
      return {HTTPRouteKey::POST_DATA, std::move(req)};
    }
    return {static_cast<HTTPRouteKey>(0), std::move(req)};
  }
};

struct HTTPReattacher {
  static HTTPResponse reattach(HTTPRouteKey key, HTTPResponse res) {
    if (key == HTTPRouteKey::GET_USER) {
      res.headers["x-route"] = "user";
    } else if (key == HTTPRouteKey::POST_DATA) {
      res.headers["x-route"] = "data";
    }
    return res;
  }
};

struct HTTPErrorGenerator {
  static HTTPResponse generate(HTTPRouteKey) {
    HTTPResponse res;
    res.status_code = 404;
    res.body = std::string("Not Found");
    return res;
  }
};

class HTTPMuxPipelineHandler
    : public PipelineHandler<
          HTTPMuxPipelineHandler, HTTPContext, HTTPResponse,
          Router<HTTPExtractor, HTTPReattacher, HTTPErrorGenerator,
                 Route<HTTPRouteKey::GET_USER, GetUserPipeline>,
                 Route<HTTPRouteKey::POST_DATA, PostDataPipeline>>> {
 public:
  HTTPMuxPipelineHandler(
      HTTPContext* ctx,
      std::function<void(uint64_t, HTTPResponse)> final_out = {})
      : PipelineHandler<
            HTTPMuxPipelineHandler, HTTPContext, HTTPResponse,
            Router<HTTPExtractor, HTTPReattacher, HTTPErrorGenerator,
                   Route<HTTPRouteKey::GET_USER, GetUserPipeline>,
                   Route<HTTPRouteKey::POST_DATA, PostDataPipeline>>>(
            ctx, std::move(final_out)) {}

  template <typename Respond>
  void handle(uint64_t token, HTTPResponse res, Respond respond) {
    respond(std::move(res));
  }
};

class HTTPMuxTest : public ::testing::Test {
 protected:
  void SetUp() override { ctx_.api_key = "secret_key"; }
  HTTPContext ctx_;
};

TEST_F(HTTPMuxTest, MuxGetUserRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_,
                                 [&final_response](uint64_t, HTTPResponse res) {
                                   final_response = std::move(res);
                                 });
  handler.start();
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/user";

  handler.on_data_impl(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 200);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "User: Alice");
  EXPECT_EQ(final_response.headers["x-route"], "user");
}

TEST_F(HTTPMuxTest, MuxPostDataRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_,
                                 [&final_response](uint64_t, HTTPResponse res) {
                                   final_response = std::move(res);
                                 });
  handler.start();
  HTTPRequest req;
  req.method = HTTPMethod::Post;
  req.request_uri = "/data";

  handler.on_data_impl(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 201);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Data Created");
  EXPECT_EQ(final_response.headers["x-route"], "data");
}

TEST_F(HTTPMuxTest, MuxNotFoundRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_,
                                 [&final_response](uint64_t, HTTPResponse res) {
                                   final_response = std::move(res);
                                 });
  handler.start();
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/unknown";

  handler.on_data_impl(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 404);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Not Found");
}

}  // namespace
}  // namespace synapse
