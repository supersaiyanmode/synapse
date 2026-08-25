/**
 * @file test_http_basic.cc
 * @brief Tests basic HTTP Client and Server features.
 *
 * Common Setup:
 * - SynapseCommonFixture: Starts an HTTPServer instance on port 40789.
 * - Uses client/server schedulers to dispatch and handle async HTTP queries.
 */

#include <gtest/gtest.h>
#include <synapse/client.h>
#include <synapse/http_client.h>
#include <synapse/http_server.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "../synapse_test_fixture.h"

namespace synapse {

using HTTPBasicTest = SynapseCommonFixture;

TEST_F(HTTPBasicTest, BasicGetRequest) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_handler("/hello", [](const HTTPRequest&) {
    HTTPResponse resp;
    resp.status_code = 200;
    resp.body = std::string("world");
    return resp;
  });

  HTTPRequest req{HTTPMethod::Get, "http://localhost:40789/hello"};

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "world");
}

TEST_F(HTTPBasicTest, FallbackHandler) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_fallback_handler([](const HTTPRequest&) {
    HTTPResponse resp;
    resp.status_code = 404;
    resp.body = std::string("custom not found");
    return resp;
  });

  HTTPRequest req{HTTPMethod::Get, "http://localhost:40789/unknown"};

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 404);
  EXPECT_EQ(std::get<std::string>(resp.body), "custom not found");
}

TEST_F(HTTPBasicTest, PostWithBody) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_handler("/post", [](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 200;
    if (req.method == HTTPMethod::Post &&
        std::holds_alternative<std::string>(req.body)) {
      resp.body = "Echo: " + std::get<std::string>(req.body);
    } else {
      resp.body = std::string("fail");
    }
    return resp;
  });

  HTTPRequest req{HTTPMethod::Post,
                  "http://localhost:40789/post",
                  {},
                  {},
                  std::string("hello world")};

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "Echo: hello world");
}

TEST_F(HTTPBasicTest, ClientGetRequest) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_handler("/test", [](const HTTPRequest&) {
    HTTPResponse resp;
    resp.status_code = 200;
    resp.body = std::string("client_test_ok");
    return resp;
  });

  HTTPRequest req{HTTPMethod::Get, "http://localhost:40789/test"};

  client_->open_http(std::move(req),
                     [&resp_promise](const HTTPResponse& resp) {
                       resp_promise.set_value(resp);
                     });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "client_test_ok");
}

TEST_F(HTTPBasicTest, MultipleHttpRequestsFromSameClient) {
  server_->register_handler("/echo_batch", [](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 200;
    if (std::holds_alternative<std::string>(req.body)) {
      resp.body = "Batch: " + std::get<std::string>(req.body);
    } else {
      resp.body = std::string("empty");
    }
    return resp;
  });

  constexpr int kNumRequests = 10;
  std::vector<std::future<HTTPResponse>> futures;
  futures.reserve(kNumRequests);

  for (int i = 0; i < kNumRequests; ++i) {
    auto promise = std::make_shared<std::promise<HTTPResponse>>();
    futures.push_back(promise->get_future());

    HTTPRequest req{HTTPMethod::Post,
                    "http://127.0.0.1:40789/echo_batch",
                    {},
                    {},
                    std::string("req_") + std::to_string(i)};
    client_->open_http(std::move(req),
                       [promise](const HTTPResponse& resp) {
                         promise->set_value(resp);
                       });
  }

  for (int i = 0; i < kNumRequests; ++i) {
    ASSERT_EQ(futures[i].wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto resp = futures[i].get();
    EXPECT_EQ(resp.status_code, 200);
    EXPECT_EQ(std::get<std::string>(resp.body),
              "Batch: req_" + std::to_string(i));
  }
}

}  // namespace synapse
