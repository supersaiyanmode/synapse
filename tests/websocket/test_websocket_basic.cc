/**
 * @file test_websocket_basic.cc
 * @brief Tests basic WebSocket Client and Server functionality using the
 * raw WebSocketConnectionHandler API (no pipeline).
 *
 * Common Setup:
 * - SynapseCommonFixture: HTTP/WS server running on port 40789.
 * - EchoHandler: Simple server-side handler that echoes back received frames.
 */

#include <gtest/gtest.h>
#include <synapse/websocket.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "../synapse_test_fixture.h"

namespace synapse {
namespace {

class EchoHandler : public WebSocketConnectionHandler {
 public:
  using WebSocketConnectionHandler::WebSocketConnectionHandler;

  void on_data(std::vector<uint8_t> data) override { send(std::move(data)); }
};

class ClientHandler : public WebSocketConnectionHandler {
 public:
  ClientHandler(WebSocketConnection conn, std::promise<std::string>& p)
      : WebSocketConnectionHandler(std::move(conn)), promise_(p) {}

  void on_data(std::vector<uint8_t> data) override {
    promise_.set_value(std::string(data.begin(), data.end()));
  }

 private:
  std::promise<std::string>& promise_;
};

class WebSocketBasicTest : public SynapseCommonFixture {};

TEST_F(WebSocketBasicTest, EndToEndEcho) {
  server_->register_handler(
      "/ws_echo",
      std::make_unique<WebSocketController>([](WebSocketConnection conn) {
        return std::make_unique<EchoHandler>(std::move(conn));
      }));

  std::promise<std::string> promise;
  auto future = promise.get_future();

  auto* client = connect<WebSocketConnectionHandler>(
      "/ws_echo", [&promise](WebSocketConnection conn) {
        return std::make_unique<ClientHandler>(std::move(conn), promise);
      });

  ASSERT_NE(client, nullptr);

  std::string test_msg = "synapse_websocket_ok";
  client->send(std::vector<uint8_t>(test_msg.begin(), test_msg.end()));

  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(future.get(), test_msg);
}

TEST_F(WebSocketBasicTest, UnifiedClientEndToEndEcho) {
  server_->register_handler(
      "/ws_echo_unified",
      std::make_unique<WebSocketController>([](WebSocketConnection conn) {
        return std::make_unique<EchoHandler>(std::move(conn));
      }));

  auto promise = std::make_shared<std::promise<std::string>>();
  auto future = promise->get_future();

  std::string url = "ws://127.0.0.1:40789/ws_echo_unified";
  auto* ws_client = client_->open_websocket(
      url, [promise](WebSocketConnection conn) {
        return std::make_unique<ClientHandler>(std::move(conn), *promise);
      });

  ASSERT_NE(ws_client, nullptr);

  std::string test_msg = "unified_websocket_ok";
  ws_client->send(std::vector<uint8_t>(test_msg.begin(), test_msg.end()));

  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(future.get(), test_msg);
}

}  // namespace
}  // namespace synapse
