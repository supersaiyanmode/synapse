#include <gtest/gtest.h>
#include <synapse/http_pipeline.h>
#include <synapse/mux.h>

#include <algorithm>
#include <string>

namespace synapse {

struct HTTPContext {
  std::string api_key;
  bool authorized = false;
};

// Middleware 1: Auth check based on authorization header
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

// Middleware 2: Transforms referer header (our data carrier) to uppercase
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
  TestHTTPPipelineHandler(HTTPContext* ctx,
                          std::function<void(HTTPResponse)> final_out = {})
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

  handler.on_data(0, std::move(req));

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

  handler.on_data(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 200);

  // Verify data was transformed by middleware (uppercased) and handled by
  // business logic
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Echo: HELLO SYNAPSE");

  // Verify backward path added the header (normalization in server makes it
  // lowercase)
  EXPECT_EQ(final_response.headers["location"], "http://auth_success");
}

enum class HTTPRouteKey { GET_USER = 1, POST_DATA = 2 };

struct GetUserHandler {
  template <typename Respond>
  void handle(HTTPContext*, HTTPRequest req, Respond respond) {
    HTTPResponse res;
    res.status_code = 200;
    res.body = std::string("User: Alice");
    respond(std::move(res));
  }
};

struct PostDataHandler {
  template <typename Respond>
  void handle(HTTPContext*, HTTPRequest req, Respond respond) {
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
                 Route<HTTPRouteKey::GET_USER, GetUserHandler>,
                 Route<HTTPRouteKey::POST_DATA, PostDataHandler>>> {
 public:
  HTTPMuxPipelineHandler(HTTPContext* ctx,
                         std::function<void(HTTPResponse)> final_out = {})
      : PipelineHandler<
            HTTPMuxPipelineHandler, HTTPContext, HTTPResponse,
            Router<HTTPExtractor, HTTPReattacher, HTTPErrorGenerator,
                   Route<HTTPRouteKey::GET_USER, GetUserHandler>,
                   Route<HTTPRouteKey::POST_DATA, PostDataHandler>>>(
            ctx, std::move(final_out)) {}

  template <typename Respond>
  void handle(uint64_t token, HTTPResponse res, Respond respond) {
    respond(std::move(res));
  }
};

TEST_F(HTTPPipelineTest, MuxGetUserRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_, [&final_response](HTTPResponse res) {
    final_response = std::move(res);
  });
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/user";

  handler.on_data(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 200);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "User: Alice");
  EXPECT_EQ(final_response.headers["x-route"], "user");
}

TEST_F(HTTPPipelineTest, MuxPostDataRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_, [&final_response](HTTPResponse res) {
    final_response = std::move(res);
  });
  HTTPRequest req;
  req.method = HTTPMethod::Post;
  req.request_uri = "/data";

  handler.on_data(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 201);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Data Created");
  EXPECT_EQ(final_response.headers["x-route"], "data");
}

TEST_F(HTTPPipelineTest, MuxNotFoundRoute) {
  HTTPResponse final_response;
  HTTPMuxPipelineHandler handler(&ctx_, [&final_response](HTTPResponse res) {
    final_response = std::move(res);
  });
  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "/unknown";

  handler.on_data(0, std::move(req));

  EXPECT_EQ(final_response.status_code, 404);
  ASSERT_TRUE(std::holds_alternative<std::string>(final_response.body));
  EXPECT_EQ(std::get<std::string>(final_response.body), "Not Found");
}

}  // namespace synapse
