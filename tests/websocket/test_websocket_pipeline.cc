/**
 * @file test_websocket_pipeline.cc
 * @brief Tests WebSocket pipelines with connection-isolated middleware states.
 *
 * Common Setup:
 * - PipelineContext: shared global context.
 * - IncrementingMiddleware: tracks a session-isolated counter on each request.
 * - WebSocketPipelineHandler: handles incoming frames and replies back.
 * - ClientWebSocketPipeline: client-side pipeline handler.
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

struct ClientPipelineContext {
  std::mutex mutex;
  std::vector<std::string> received_messages;
  std::queue<std::promise<std::string>> promises;

  std::future<std::string> expect_message() {
    std::lock_guard<std::mutex> lock(mutex);
    std::promise<std::string> p;
    auto f = p.get_future();
    if (!received_messages.empty()) {
      p.set_value(received_messages.front());
      received_messages.erase(received_messages.begin());
    } else {
      promises.push(std::move(p));
    }
    return f;
  }
};

class ClientWebSocketPipeline
    : public PipelineHandler<ClientWebSocketPipeline, ClientPipelineContext,
                             std::vector<uint8_t>> {
 public:
  template <typename Responder>
  ClientWebSocketPipeline(ClientPipelineContext* ctx, Responder responder)
      : PipelineHandler(ctx, std::move(responder)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    std::string msg(data.begin(), data.end());
    std::lock_guard<std::mutex> lock(global_ctx()->mutex);
    if (!global_ctx()->promises.empty()) {
      global_ctx()->promises.front().set_value(msg);
      global_ctx()->promises.pop();
    } else {
      global_ctx()->received_messages.push_back(msg);
    }
  }
};

struct PipelineContext {};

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

  ClientPipelineContext client_ctx1;
  std::promise<ClientWebSocketPipeline*> pipeline_promise1;
  auto pipeline_future1 = pipeline_promise1.get_future();
  auto inner_factory1 = [&client_ctx1, &pipeline_promise1](auto responder) {
    auto p = std::make_unique<ClientWebSocketPipeline>(&client_ctx1,
                                                       std::move(responder));
    pipeline_promise1.set_value(p.get());
    return p;
  };
  auto client_factory_wrapped1 = make_websocket_client_pipeline(inner_factory1);
  using ClientWrapper1 = WebSocketPipelineWrapper<decltype(inner_factory1)>;

  auto* client1 =
      connect<ClientWrapper1>("/ws_pipeline", client_factory_wrapped1);
  ASSERT_NE(client1, nullptr);
  auto* pipeline1 = pipeline_future1.get();
  ASSERT_NE(pipeline1, nullptr);

  ClientPipelineContext client_ctx2;
  std::promise<ClientWebSocketPipeline*> pipeline_promise2;
  auto pipeline_future2 = pipeline_promise2.get_future();
  auto inner_factory2 = [&client_ctx2, &pipeline_promise2](auto responder) {
    auto p = std::make_unique<ClientWebSocketPipeline>(&client_ctx2,
                                                       std::move(responder));
    pipeline_promise2.set_value(p.get());
    return p;
  };
  auto client_factory_wrapped2 = make_websocket_client_pipeline(inner_factory2);
  using ClientWrapper2 = WebSocketPipelineWrapper<decltype(inner_factory2)>;

  auto* client2 =
      connect<ClientWrapper2>("/ws_pipeline", client_factory_wrapped2);
  ASSERT_NE(client2, nullptr);
  auto* pipeline2 = pipeline_future2.get();
  ASSERT_NE(pipeline2, nullptr);

  auto f1_1 = client_ctx1.expect_message();
  auto f2_1 = client_ctx2.expect_message();
  auto f1_2 = client_ctx1.expect_message();
  auto f2_2 = client_ctx2.expect_message();

  auto send_text = [](ClientWebSocketPipeline* p, const std::string& msg) {
    p->send_data(std::vector<uint8_t>(msg.begin(), msg.end()));
  };

  send_text(pipeline1, "hello");
  send_text(pipeline2, "world");
  send_text(pipeline1, "foo");
  send_text(pipeline2, "bar");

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
