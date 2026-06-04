#include <synapse/websocket.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "synapse_test_fixture.h"

namespace synapse {

using WebSocketTest = SynapseCommonFixture;

class EchoHandler : public WebSocketConnectionHandler {
 public:
  using WebSocketConnectionHandler::WebSocketConnectionHandler;
  void on_data(std::vector<uint8_t> data) override {
    conn_.send(std::move(data));
  }
};

class ClientHandler : public WebSocketConnectionHandler {
 public:
  ClientHandler(WebSocketConnection conn, std::promise<std::string>& promise,
                std::promise<void>& connect_promise)
      : WebSocketConnectionHandler(std::move(conn)),
        promise_(promise),
        connect_promise_(connect_promise) {
    connect_promise_.set_value();
  }
  void on_data(std::vector<uint8_t> data) override {
    std::string msg(data.begin(), data.end());
    promise_.set_value(msg);
  }

  void send(std::vector<uint8_t> data) { conn_.send(std::move(data)); }

 private:
  std::promise<std::string>& promise_;
  std::promise<void>& connect_promise_;
};

TEST_F(WebSocketTest, EndToEndEcho) {
  server_->register_handler(
      "/ws_echo",
      std::make_unique<WebSocketController>([](WebSocketConnection conn) {
        return std::make_unique<EchoHandler>(std::move(conn));
      }));

  std::promise<std::string> promise;
  auto future = promise.get_future();
  std::promise<ClientHandler*> client_promise;
  auto client_future = client_promise.get_future();
  std::promise<void> connect_promise;
  auto connect_future = connect_promise.get_future();

  new_connection(
      "/ws_echo", [&promise, &connect_promise, &client_promise](WebSocketConnection conn) {
        auto handler = std::make_unique<ClientHandler>(std::move(conn), promise,
                                                       connect_promise);
        client_promise.set_value(handler.get());
        return handler;
      });

  // Wait for connection
  auto connect_status = connect_future.wait_for(std::chrono::seconds(2));
  ASSERT_EQ(connect_status, std::future_status::ready)
      << "WebSocket connection timed out";

  auto* client = client_future.get();

  std::string test_msg = "synapse_websocket_ok";
  std::vector<uint8_t> data(test_msg.begin(), test_msg.end());

  client->send(std::move(data));

  auto status = future.wait_for(std::chrono::seconds(2));

  if (status == std::future_status::ready) {
    EXPECT_EQ(future.get(), test_msg);
  } else {
    FAIL() << "WebSocket echo timed out after 2s";
  }
}

}  // namespace synapse
