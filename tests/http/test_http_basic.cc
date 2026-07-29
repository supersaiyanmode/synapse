/**
 * @file test_http_basic.cc
 * @brief Tests basic HTTP Client and Server features.
 *
 * Common Setup:
 * - SynapseCommonFixture: Starts an HTTPServer instance on port 40789.
 * - Uses client/server schedulers to dispatch and handle async HTTP queries.
 */

#include <gtest/gtest.h>
#include <synapse/http_client.h>
#include <synapse/http_server.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>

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

  open_http(&server_scheduler_, std::move(req),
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

  open_http(&server_scheduler_, std::move(req),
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

  open_http(&server_scheduler_, std::move(req),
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

  open_http(&client_scheduler_, std::move(req),
            [&resp_promise](const HTTPResponse& resp) {
              resp_promise.set_value(resp);
            });

  ASSERT_EQ(resp_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "client_test_ok");
}

}  // namespace synapse
