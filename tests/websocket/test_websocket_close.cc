#include <gtest/gtest.h>
#include <synapse/websocket.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "../synapse_test_fixture.h"

namespace synapse {
namespace {

class TrackedServerHandler : public WebSocketConnectionHandler {
 public:
  TrackedServerHandler(WebSocketConnection conn,
                       std::promise<void>& destroy_promise)
      : WebSocketConnectionHandler(std::move(conn)),
        destroy_promise_(destroy_promise) {}

  ~TrackedServerHandler() override {
    try {
      destroy_promise_.set_value();
    } catch (...) {
      // Ignore if set_value was already called
    }
  }

  void on_data(std::vector<uint8_t> data) override {}

 private:
  std::promise<void>& destroy_promise_;
};

class TrackedClientHandler : public WebSocketConnectionHandler {
 public:
  TrackedClientHandler(WebSocketConnection conn,
                       std::promise<void>& destroy_promise)
      : WebSocketConnectionHandler(std::move(conn)),
        destroy_promise_(destroy_promise) {}

  ~TrackedClientHandler() override {
    try {
      destroy_promise_.set_value();
    } catch (...) {
      // Ignore if set_value was already called
    }
  }

  void on_data(std::vector<uint8_t> data) override {}

 private:
  std::promise<void>& destroy_promise_;
};

class WebSocketCloseTest : public SynapseCommonFixture {};

TEST_F(WebSocketCloseTest, ClientInitiatedClose) {
  std::promise<void> server_destroy_promise;
  auto server_destroy_future = server_destroy_promise.get_future();

  server_->register_handler(
      "/ws_close", std::make_unique<WebSocketController>(
                       [&server_destroy_promise](WebSocketConnection conn) {
                         return std::make_unique<TrackedServerHandler>(
                             std::move(conn), server_destroy_promise);
                       }));

  std::promise<void> client_destroy_promise;
  auto client_destroy_future = client_destroy_promise.get_future();

  auto client_factory = [&client_destroy_promise](WebSocketConnection conn) {
    return std::make_unique<TrackedClientHandler>(std::move(conn),
                                                  client_destroy_promise);
  };

  std::string url = "ws://127.0.0.1:" + std::to_string(kTestPort) + "/ws_close";

  std::promise<std::shared_ptr<WebSocketClient>> client_promise;
  auto client_future = client_promise.get_future();

  client_scheduler_.schedule(
      [this, url, client_factory, &client_promise]() mutable {
        auto c =
            open_websocket(&client_scheduler_, url, std::move(client_factory));
        client_promise.set_value(std::move(c));
      },
      std::chrono::milliseconds(0));

  ASSERT_EQ(client_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto client = client_future.get();
  ASSERT_NE(client, nullptr);

  // Give it a moment to establish the connection fully
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Close the client connection
  client->close();

  // Verify that the handlers on both sides are destroyed
  EXPECT_EQ(server_destroy_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(client_destroy_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
}

TEST_F(WebSocketCloseTest, UnifiedClientInitiatedClose) {
  auto server_destroy_promise = std::make_shared<std::promise<void>>();
  auto server_destroy_future = server_destroy_promise->get_future();

  server_->register_handler(
      "/ws_close_unified",
      std::make_unique<WebSocketController>([server_destroy_promise](WebSocketConnection conn) {
        return std::make_unique<TrackedServerHandler>(std::move(conn), *server_destroy_promise);
      }));

  auto client_destroy_promise = std::make_shared<std::promise<void>>();
  auto client_destroy_future = client_destroy_promise->get_future();

  std::string url = "ws://127.0.0.1:" + std::to_string(kTestPort) + "/ws_close_unified";

  auto* ws_client = client_->open_websocket(
      url, [client_destroy_promise](WebSocketConnection conn) {
        return std::make_unique<TrackedClientHandler>(std::move(conn), *client_destroy_promise);
      });

  ASSERT_NE(ws_client, nullptr);

  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  ws_client->close();

  EXPECT_EQ(server_destroy_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(client_destroy_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
}

}  // namespace
}  // namespace synapse
