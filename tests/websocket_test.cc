#include <gtest/gtest.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace synapse {

class EchoController : public WebSocketController {
 public:
  void on_connect(WebSocketConnection conn) override {}
  void on_disconnect(WebSocketConnection conn) override {}
  void on_data(WebSocketConnection conn, std::vector<uint8_t> data) override {
    conn.send(std::move(data));
  }
};

class ClientController : public WebSocketController {
 public:
  ClientController(std::promise<std::string>& promise,
                   std::promise<void>& connect_promise)
      : promise_(promise), connect_promise_(connect_promise) {}
  void on_connect(WebSocketConnection conn) override {
    connect_promise_.set_value();
  }
  void on_disconnect(WebSocketConnection conn) override {}
  void on_data(WebSocketConnection conn, std::vector<uint8_t> data) override {
    std::string msg(data.begin(), data.end());
    promise_.set_value(msg);
  }

 private:
  std::promise<std::string>& promise_;
  std::promise<void>& connect_promise_;
};

TEST(WebSocketTest, EndToEndEcho) {
  ThreadedScheduler scheduler;
  HTTPServer server(&scheduler, 8084);
  server.register_handler("/ws_echo", std::make_unique<EchoController>());

  std::promise<std::string> promise;
  auto future = promise.get_future();
  std::promise<void> connect_promise;
  auto connect_future = connect_promise.get_future();

  auto controller =
      std::make_shared<ClientController>(promise, connect_promise);

  WebSocketConnection conn =
      open_websocket(&scheduler, "ws://localhost:8084/ws_echo", controller);

  // Wait for connection
  auto connect_status = connect_future.wait_for(std::chrono::seconds(2));
  ASSERT_EQ(connect_status, std::future_status::ready)
      << "WebSocket connection timed out";

  std::string test_msg = "synapse_websocket_ok";
  std::vector<uint8_t> data(test_msg.begin(), test_msg.end());

  conn.send(std::move(data));

  auto status = future.wait_for(std::chrono::seconds(2));

  if (status == std::future_status::ready) {
    EXPECT_EQ(future.get(), test_msg);
  } else {
    FAIL() << "WebSocket echo timed out after 2s";
  }
}

}  // namespace synapse
