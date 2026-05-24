#include <synapse/http_client.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "synapse_test_fixture.h"

namespace synapse {

using HTTPServerTest = SynapseCommonFixture;

TEST_F(HTTPServerTest, BasicGetRequest) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_handler("/hello", [](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 200;
    resp.body = std::string("world");
    return resp;
  });

  // Give the server a moment to start and bind to the port.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:40789/hello";

  open_http(&server_scheduler_, std::move(req),
            [&resp_promise](const HTTPResponse& resp) {
              resp_promise.set_value(resp);
            });

  auto status = resp_future.wait_for(std::chrono::seconds(5));
  ASSERT_EQ(status, std::future_status::ready) << "Test timed out";

  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "world");
}

TEST_F(HTTPServerTest, FallbackHandler) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_fallback_handler([](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 404;
    resp.body = std::string("custom not found");
    return resp;
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:40789/unknown";

  open_http(&server_scheduler_, std::move(req),
            [&resp_promise](const HTTPResponse& resp) {
              resp_promise.set_value(resp);
            });

  auto status = resp_future.wait_for(std::chrono::seconds(5));
  ASSERT_EQ(status, std::future_status::ready) << "Test timed out";

  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 404);
  EXPECT_EQ(std::get<std::string>(resp.body), "custom not found");
}

}  // namespace synapse
