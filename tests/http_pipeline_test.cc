#include <gtest/gtest.h>
#include <synapse/http_pipeline.h>

#include <algorithm>
#include <string>

namespace synapse {

struct HTTPContext {
  std::string api_key;
  bool authorized = false;
};

// Middleware 1: Auth check based on authorization header
struct HTTPAuthMiddleware {
  template <typename Next, typename Respond>
  void preprocess_request(HTTPContext* ctx, HTTPRequest req, Next next,
                          Respond respond) {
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

  template <typename Next>
  void postprocess_response(HTTPContext* ctx, HTTPResponse res, Next next) {
    if (ctx->authorized) {
      // Use a standard header (Location) for testing so the client can extract
      // it easily via tokens.
      res.headers["location"] = "http://auth_success";
    }
    next(std::move(res));
  }
};

// Middleware 2: Transforms referer header (our data carrier) to uppercase
struct HTTPTransformMiddleware {
  template <typename Next, typename Respond>
  void preprocess_request(HTTPContext* ctx, HTTPRequest req, Next next,
                          Respond) {
    auto it = req.headers.find("referer");
    if (it != req.headers.end()) {
      std::string s = it->second;
      std::transform(s.begin(), s.end(), s.begin(),
                     [](unsigned char c) { return std::toupper(c); });
      req.headers["referer"] = std::move(s);
    }
    next(std::move(req));
  }

  template <typename Next>
  void postprocess_response(HTTPContext* ctx, HTTPResponse res, Next next) {
    next(std::move(res));
  }
};

class TestHTTPPipelineHandler
    : public PipelineHandler<TestHTTPPipelineHandler, HTTPContext, HTTPResponse,
                             HTTPAuthMiddleware, HTTPTransformMiddleware> {
 public:
  TestHTTPPipelineHandler(HTTPContext* ctx,
                          std::function<void(HTTPResponse)> final_out = {})
      : PipelineHandler<TestHTTPPipelineHandler, HTTPContext, HTTPResponse,
                        HTTPAuthMiddleware, HTTPTransformMiddleware>(
            ctx, std::move(final_out)) {}

  template <typename Respond>
  void handle(HTTPRequest req, Respond respond) {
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

class HTTPPipelineTest : public ::testing::Test {
 protected:
  void SetUp() override { ctx_.api_key = "secret_key"; }

  HTTPContext ctx_;
};

TEST_F(HTTPPipelineTest, Unauthorized) {
  HTTPResponse final_response;
  TestHTTPPipelineHandler handler(&ctx_, [&final_response](HTTPResponse res) {
    final_response = std::move(res);
  });
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/api";
  req.headers["authorization"] = "wrong_key";
  req.headers["referer"] = "hello";

  handler.on_data(std::move(req));

  EXPECT_EQ(final_response.status_code, 401);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Unauthorized");
}

TEST_F(HTTPPipelineTest, SuccessfulFlow) {
  HTTPResponse final_response;
  TestHTTPPipelineHandler handler(&ctx_, [&final_response](HTTPResponse res) {
    final_response = std::move(res);
  });
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/api";
  req.headers["authorization"] = "secret_key";
  req.headers["referer"] = "hello synapse";

  handler.on_data(std::move(req));

  EXPECT_EQ(final_response.status_code, 200);

  // Verify data was transformed by middleware (uppercased) and handled by
  // business logic
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Echo: HELLO SYNAPSE");

  // Verify backward path added the header (normalization in server makes it
  // lowercase)
  EXPECT_EQ(final_response.headers["location"], "http://auth_success");
}

}  // namespace synapse
