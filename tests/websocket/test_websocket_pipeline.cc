/**
 * @file test_websocket_pipeline.cc
 * @brief Tests WebSocket pipelines with connection-isolated middleware states.
 *
 * Common Setup:
 * - PipelineContext: shared global context.
 * - IncrementingMiddleware: tracks a session-isolated counter on each request.
 * - WebSocketPipelineHandler: handles incoming frames and replies back.
 * - PipelineClientHandler: client connection handler helper for managing
 * assertions.
 */

#include <gtest/gtest.h>
#include <synapse/pipeline.h>
#include <synapse/websocket.h>
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <future>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

#include "../synapse_test_fixture.h"

namespace synapse {

class WebSocketPipelineTest : public SynapseCommonFixture {};

class PipelineClientHandler {
 public:
  explicit PipelineClientHandler(
      std::function<void(std::vector<uint8_t>)> responder)
      : responder_(std::move(responder)) {}

  void on_data(std::vector<uint8_t> data) {
    std::string msg(data.begin(), data.end());
    std::lock_guard<std::mutex> lock(mutex_);
    if (!promises_.empty()) {
      promises_.front().set_value(msg);
      promises_.pop();
    } else {
      received_messages_.push_back(msg);
    }
  }

  void send(const std::string& msg) {
    responder_(std::vector<uint8_t>(msg.begin(), msg.end()));
  }

  std::future<std::string> expect_message() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::promise<std::string> p;
    auto f = p.get_future();
    if (!received_messages_.empty()) {
      p.set_value(received_messages_.front());
      received_messages_.erase(received_messages_.begin());
    } else {
      promises_.push(std::move(p));
    }
    return f;
  }

 private:
  std::function<void(std::vector<uint8_t>)> responder_;
  std::mutex mutex_;
  std::vector<std::string> received_messages_;
  std::queue<std::promise<std::string>> promises_;
};

struct PipelineContext {
  // Empty context
};

struct IncrementingMiddleware {
  struct SessionContext {
    int counter = 0;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next,
                          Respond respond) {
    auto& session =
        pipeline->template get_session_state<IncrementingMiddleware>();
    session.counter++;
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            std::vector<uint8_t> res, Next next) {
    auto& session =
        pipeline->template get_session_state<IncrementingMiddleware>();
    std::string res_str(res.begin(), res.end());
    res_str += ":" + std::to_string(session.counter);
    next(std::vector<uint8_t>(res_str.begin(), res_str.end()));
  }
};

class WebSocketPipelineHandler
    : public PipelineHandler<WebSocketPipelineHandler, PipelineContext,
                             std::vector<uint8_t>, IncrementingMiddleware> {
 public:
  template <typename Responder>
  WebSocketPipelineHandler(PipelineContext* ctx, Responder responder)
      : PipelineHandler<WebSocketPipelineHandler, PipelineContext,
                        std::vector<uint8_t>, IncrementingMiddleware>(
            ctx, std::move(responder)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }
};

TEST_F(WebSocketPipelineTest, PerConnectionPipelineTest) {
  PipelineContext pipeline_ctx;

  server_->register_handler(
      "/ws_pipeline", make_per_connection_websocket_server_pipeline(
                          [&pipeline_ctx](auto responder) {
                            return std::make_unique<WebSocketPipelineHandler>(
                                &pipeline_ctx, std::move(responder));
                          }));

  PipelineClientHandler* handler1 = nullptr;
  auto inner_factory1 = [&handler1](auto responder) {
    auto h = std::make_unique<PipelineClientHandler>(std::move(responder));
    handler1 = h.get();
    return h;
  };
  auto client_factory1 = make_websocket_client_pipeline(inner_factory1);

  PipelineClientHandler* handler2 = nullptr;
  auto inner_factory2 = [&handler2](auto responder) {
    auto h = std::make_unique<PipelineClientHandler>(std::move(responder));
    handler2 = h.get();
    return h;
  };
  auto client_factory2 = make_websocket_client_pipeline(inner_factory2);

  using ClientWrapper1 = WebSocketPipelineWrapper<decltype(inner_factory1)>;
  auto* client1 = connect<ClientWrapper1>("/ws_pipeline", client_factory1);
  ASSERT_NE(client1, nullptr);
  ASSERT_NE(handler1, nullptr);

  using ClientWrapper2 = WebSocketPipelineWrapper<decltype(inner_factory2)>;
  auto* client2 = connect<ClientWrapper2>("/ws_pipeline", client_factory2);
  ASSERT_NE(client2, nullptr);
  ASSERT_NE(handler2, nullptr);

  // Pre-create futures for all messages
  auto f1_1 = handler1->expect_message();
  auto f2_1 = handler2->expect_message();
  auto f1_2 = handler1->expect_message();
  auto f2_2 = handler2->expect_message();

  // Send all messages
  handler1->send("hello");
  handler2->send("world");
  handler1->send("foo");
  handler2->send("bar");

  // Verify all responses
  ASSERT_EQ(f1_1.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(f1_1.get(), "hello:1");

  ASSERT_EQ(f2_1.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(f2_1.get(), "world:1");

  ASSERT_EQ(f1_2.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(f1_2.get(), "foo:2");

  ASSERT_EQ(f2_2.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(f2_2.get(), "bar:2");
}

}  // namespace synapse
