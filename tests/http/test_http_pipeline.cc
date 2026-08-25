/**
 * @file test_http_pipeline.cc
 * @brief Integration tests for HTTP pipelines and middlewares.
 *
 * Common Setup:
 * - HTTPContext: stores auth key and authorized status.
 * - TestHTTPPipelineHandler: composed of two middlewares:
 *   1. HTTPAuthMiddleware: Validates "authorization" header. If match, marks as
 * authorized. Appends "location: http://auth_success" header to the response on
 * postprocess.
 *   2. HTTPTransformMiddleware: Uppercases the "referer" header.
 * - Handler: Echoes the referer header.
 */

#include <gtest/gtest.h>
#include <synapse/client.h>
#include <synapse/http_client.h>
#include <synapse/http_pipeline.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <string>

#include "../synapse_test_fixture.h"

namespace synapse {
namespace {

struct HTTPContext {
  std::string api_key;
  bool authorized = false;
};

struct HTTPAuthMiddleware {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token, HTTPRequest req,
                          Next next, Respond respond) {
    auto* ctx = pipeline->global_ctx();
    auto it = req.headers.find("authorization");
    if (it != req.headers.end() && it->second == ctx->api_key) {
      ctx->authorized = true;
      next(std::move(req));
    } else {
      HTTPResponse res;
      res.status_code = 401;
      res.body = std::string("Unauthorized");
      respond(std::move(res));
    }
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            HTTPResponse res, Next next) {
    auto* ctx = pipeline->global_ctx();
    if (ctx->authorized) {
      res.headers["location"] = "http://auth_success";
    }
    next(std::move(res));
  }
};

struct HTTPTransformMiddleware {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token, HTTPRequest req,
                          Next next, Respond) {
    auto it = req.headers.find("referer");
    if (it != req.headers.end()) {
      std::string s = it->second;
      std::transform(s.begin(), s.end(), s.begin(),
                     [](unsigned char c) { return std::toupper(c); });
      req.headers["referer"] = std::move(s);
    }
    next(std::move(req));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            HTTPResponse res, Next next) {
    next(std::move(res));
  }
};

class TestHTTPPipelineHandler
    : public PipelineHandler<TestHTTPPipelineHandler, HTTPContext, HTTPResponse,
                             HTTPAuthMiddleware, HTTPTransformMiddleware> {
 public:
  TestHTTPPipelineHandler(
      HTTPContext* ctx,
      std::function<void(uint64_t, HTTPResponse)> final_out = {})
      : PipelineHandler<TestHTTPPipelineHandler, HTTPContext, HTTPResponse,
                        HTTPAuthMiddleware, HTTPTransformMiddleware>(
            ctx, std::move(final_out)) {}

  template <typename Respond>
  void handle(uint64_t token, HTTPRequest req, Respond respond) {
    HTTPResponse res;
    res.status_code = 200;
    auto it = req.headers.find("referer");
    if (it != req.headers.end()) {
      res.body = "Echo: " + it->second;
    } else {
      res.body = std::string("Echo: No data");
    }
    respond(std::move(res));
  }
};

class HTTPPipelineTest : public SynapseCommonFixture {
 protected:
  void SetUp() override {
    SynapseCommonFixture::SetUp();
    ctx_.api_key = "secret_key";
    ctx_.authorized = false;
  }

  HTTPContext ctx_;
};

TEST_F(HTTPPipelineTest, Unauthorized) {
  server_->register_handler("/api",
                            make_http_pipeline<TestHTTPPipelineHandler>(&ctx_));

  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:40789/api";
  req.headers["authorization"] = "wrong_key";
  req.headers["referer"] = "hello";

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);

  auto res = resp_future.get();
  EXPECT_EQ(res.status_code, 401);
  ASSERT_TRUE(std::holds_alternative<std::string>(res.body));
  EXPECT_EQ(std::get<std::string>(res.body), "Unauthorized");
}

TEST_F(HTTPPipelineTest, SuccessfulFlow) {
  server_->register_handler("/api",
                            make_http_pipeline<TestHTTPPipelineHandler>(&ctx_));

  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:40789/api";
  req.headers["authorization"] = "secret_key";
  req.headers["referer"] = "hello synapse";

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);

  auto res = resp_future.get();
  EXPECT_EQ(res.status_code, 200);
  ASSERT_TRUE(std::holds_alternative<std::string>(res.body));
  EXPECT_EQ(std::get<std::string>(res.body), "Echo: HELLO SYNAPSE");
  EXPECT_EQ(res.headers["location"], "http://auth_success");
}

}  // namespace
}  // namespace synapse
