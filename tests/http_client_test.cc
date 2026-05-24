#include <synapse/http_client.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "synapse_test_fixture.h"

namespace synapse {

using HTTPClientTest = SynapseCommonFixture;

TEST_F(HTTPClientTest, BasicGetRequest) {
  std::promise<HTTPResponse> resp_promise;
  auto resp_future = resp_promise.get_future();

  server_->register_handler("/test", [](const HTTPRequest& req) {
    HTTPResponse resp;
    resp.status_code = 200;
    resp.body = std::string("client_test_ok");
    return resp;
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  HTTPRequest req;
  req.method = HTTPMethod::Get;
  req.request_uri = "http://localhost:40789/test";

  open_http(&client_scheduler_, std::move(req),
            [&resp_promise](const HTTPResponse& resp) {
              resp_promise.set_value(resp);
            });

  auto status = resp_future.wait_for(std::chrono::seconds(5));
  ASSERT_EQ(status, std::future_status::ready) << "Test timed out";

  auto resp = resp_future.get();
  EXPECT_EQ(resp.status_code, 200);
  EXPECT_EQ(std::get<std::string>(resp.body), "client_test_ok");
}

}  // namespace synapse
