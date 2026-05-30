#include <synapse/http_pipeline.h>
#include <synapse/http_client.h>
#include <synapse/threaded_scheduler.h>

#include <chrono>
#include <future>
#include <string>
#include <vector>
#include <algorithm>

#include "synapse_test_fixture.h"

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
        // Use a standard header (Location) for testing so the client can extract it easily via tokens.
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
                       [](unsigned char c){ return std::toupper(c); });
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
    : public HTTPPipelineHandler<TestHTTPPipelineHandler, HTTPContext,
                                 HTTPAuthMiddleware, HTTPTransformMiddleware> {
 public:
  explicit TestHTTPPipelineHandler(HTTPContext* ctx)
      : HTTPPipelineHandler(ctx) {}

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

class HTTPPipelineTest : public SynapseCommonFixture {
 protected:
  void SetUp() override {
    SynapseCommonFixture::SetUp();
    ctx_.api_key = "secret_key";
    
    // Register the pipeline using the factory helper
    server_->register_handler("/api", make_http_pipeline<TestHTTPPipelineHandler>(&ctx_));
  }

  HTTPResponse ExecuteRequest(const std::string& key, const std::string& data) {
    std::promise<HTTPResponse> promise;
    auto future = promise.get_future();

    HTTPRequest req;
    req.method = HTTPMethod::Get;
    req.request_uri = "http://127.0.0.1:" + std::to_string(kTestPort) + "/api";
    if (!key.empty()) {
      req.headers["authorization"] = key;
    }
    if (!data.empty()) {
        req.headers["referer"] = data;
    }

    open_http(&client_scheduler_, std::move(req),
              [&promise](const HTTPResponse& resp) {
                promise.set_value(resp);
              });

    if (future.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
      return {504, {}, std::string("Timeout")};
    }
    return future.get();
  }

  HTTPContext ctx_;
};

TEST_F(HTTPPipelineTest, Unauthorized) {
  auto res = ExecuteRequest("wrong_key", "hello");
  EXPECT_EQ(res.status_code, 401);
  ASSERT_TRUE(std::holds_alternative<std::string>(res.body));
  EXPECT_EQ(std::get<std::string>(res.body), "Unauthorized");
}

TEST_F(HTTPPipelineTest, SuccessfulFlow) {
  auto res = ExecuteRequest("secret_key", "hello synapse");
  EXPECT_EQ(res.status_code, 200);
  
  // Verify data was transformed by middleware (uppercased) and handled by business logic
  ASSERT_TRUE(std::holds_alternative<std::string>(res.body));
  EXPECT_EQ(std::get<std::string>(res.body), "Echo: HELLO SYNAPSE");
  
  // Verify backward path added the header (normalization in server makes it lowercase)
  EXPECT_EQ(res.headers["location"], "http://auth_success");
}

}  // namespace synapse
