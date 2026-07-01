/**
 * @file test_websocket_basic.cc
 * @brief Tests basic WebSocket Client and Server functionality using the per-connection pipeline API.
 *
 * Common Setup:
 * - SynapseCommonFixture: HTTP/WS server running on port 40789.
 * - EchoPipeline: Simple server-side pipeline that echoes back received frames.
 * - ClientHandler: Client-side connection handler that processes replies.
 */

#include <gtest/gtest.h>
#include <synapse/websocket.h>
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "../synapse_test_fixture.h"

namespace synapse {
namespace {

class EchoPipeline {
 public:
  explicit EchoPipeline(std::function<void(std::vector<uint8_t>)> responder)
      : responder_(std::move(responder)) {}

  void on_data(std::vector<uint8_t> data) {
    responder_(std::move(data));
  }

 private:
  std::function<void(std::vector<uint8_t>)> responder_;
};

class ClientHandler : public WebSocketConnectionHandler {
 public:
  ClientHandler(WebSocketConnection conn, std::promise<std::string>& promise)
      : WebSocketConnectionHandler(std::move(conn)), promise_(promise) {}

  void on_data(std::vector<uint8_t> data) override {
    promise_.set_value(std::string(data.begin(), data.end()));
  }

  void send(std::vector<uint8_t> data) { conn_.send(std::move(data)); }

 private:
  std::promise<std::string>& promise_;
};

class WebSocketBasicTest : public SynapseCommonFixture {};

TEST_F(WebSocketBasicTest, EndToEndEcho) {
  server_->register_handler(
      "/ws_echo",
      make_per_connection_websocket_pipeline([](auto responder) {
        return std::make_unique<EchoPipeline>(std::move(responder));
      }));

  std::promise<std::string> promise;
  auto future = promise.get_future();

  auto* client = connect<ClientHandler>(
      "/ws_echo", [&promise](WebSocketConnection conn) {
        return std::make_unique<ClientHandler>(std::move(conn), promise);
      });

  ASSERT_NE(client, nullptr);

  std::string test_msg = "synapse_websocket_ok";
  client->send(std::vector<uint8_t>(test_msg.begin(), test_msg.end()));

  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(future.get(), test_msg);
}

}  // namespace
}  // namespace synapse
