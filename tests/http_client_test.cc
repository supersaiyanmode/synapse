#include <gtest/gtest.h>
#include <synapse/http_client.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>

namespace synapse {

TEST(HTTPClientTest, BasicGetRequest) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  ThreadedScheduler scheduler;
  HTTPServer server(&scheduler, 8083);

  server.register_handler("/test", [](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 200;
    resp.body = std::string("client_test_ok");
    return resp;
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:8083/test";

  open_http(&scheduler, std::move(req),
            [&resp_promise](const HTTPResponse& resp) {
              resp_promise.set_value(resp);
            });

  auto status = resp_future.wait_for(std::chrono::seconds(5));
  ASSERT_EQ(status, std::future_status::ready) << "HTTP Request timed out";

  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "client_test_ok");
}

}  // namespace synapse
