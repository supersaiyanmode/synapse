#include "synapse_test_fixture.h"
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <future>
#include <string>
#include <vector>

namespace synapse {

struct ConnectionContext {
  int request_count = 0;
};

struct ParserStep {
  template <typename Next>
  void operator()(WebSocketConnection, ConnectionContext* ctx,
                  std::vector<uint8_t> data, Next next) {
    ctx->request_count++;
    next(std::string(data.begin(), data.end()));
  }
};

struct Step1 {
  template <typename Next>
  void operator()(WebSocketConnection conn, ConnectionContext* ctx,
                  std::string data, Next next) {
    if (data == "1") {
      std::string resp = "Step1:" + std::to_string(ctx->request_count);
      conn.send({resp.begin(), resp.end()});
      return;
    }
    next(std::move(data));
  }
};

struct Step2 {
  template <typename Next>
  void operator()(WebSocketConnection conn, ConnectionContext* ctx,
                  std::string data, Next next) {
    if (data == "2") {
      std::string resp = "Step2:" + std::to_string(ctx->request_count);
      conn.send({resp.begin(), resp.end()});
      return;
    }
    next(std::move(data));
  }
};

struct Step3 {
  template <typename Next>
  void operator()(WebSocketConnection conn, ConnectionContext* ctx,
                  std::string data, Next next) {
    std::string resp = data + ":" + std::to_string(ctx->request_count);
    conn.send({resp.begin(), resp.end()});
    next(true);
  }
};

class PipelineClientHandler : public WebSocketConnectionHandler {
 public:
  PipelineClientHandler(WebSocketConnection conn,
                        std::promise<std::string>& promise,
                        std::promise<void>& connect_promise)
      : WebSocketConnectionHandler(std::move(conn)),
        promise_(promise),
        connect_promise_(connect_promise) {
    connect_promise_.set_value();
  }
  void on_data(std::vector<uint8_t> data) override {
    promise_.set_value(std::string(data.begin(), data.end()));
  }

 private:
  std::promise<std::string>& promise_;
  std::promise<void>& connect_promise_;
};

template <typename Context, typename... Steps>
class TestPipelineHandler : public PipelineHandler<Context, Steps...> {
 public:
  explicit TestPipelineHandler(WebSocketConnection conn)
      : PipelineHandler<Context, Steps...>(std::move(conn), &owned_ctx_) {}

 private:
  Context owned_ctx_;
};

class PipelineIntegrationTest : public SynapseCommonFixture {
 protected:
  void SetUp() override {
    SynapseCommonFixture::SetUp();
    server_->register_handler(
        "/pipeline", std::make_unique<WebSocketController>(
                         [](WebSocketConnection conn) {
                           return std::make_unique<TestPipelineHandler<
                               ConnectionContext, ParserStep, Step1, Step2, Step3>>(
                               std::move(conn));
                         }));
  }

  std::string Exchange(const std::string& input) {
    std::promise<std::string> promise;
    auto future = promise.get_future();
    std::promise<void> connect_promise;
    auto connect_future = connect_promise.get_future();

    WebSocketConnection conn = new_connection(
        "/pipeline",
        [&promise, &connect_promise](WebSocketConnection conn) {
          return std::make_unique<PipelineClientHandler>(std::move(conn),
                                                         promise, connect_promise);
        });

    if (connect_future.wait_for(std::chrono::seconds(2)) !=
        std::future_status::ready) {
      return "TIMEOUT_CONNECT";
    }

    conn.send({input.begin(), input.end()});

    if (future.wait_for(std::chrono::seconds(2)) != std::future_status::ready) {
      return "TIMEOUT_RESPONSE";
    }

    return future.get();
  }
};

TEST_F(PipelineIntegrationTest, Step1Intercepts) {
  EXPECT_EQ(Exchange("1"), "Step1:1");
}

TEST_F(PipelineIntegrationTest, Step2Intercepts) {
  EXPECT_EQ(Exchange("2"), "Step2:1");
}

TEST_F(PipelineIntegrationTest, Step3FallbackThree) {
  EXPECT_EQ(Exchange("3"), "3:1");
}

TEST_F(PipelineIntegrationTest, Step3FallbackHello) {
  EXPECT_EQ(Exchange("hello"), "hello:1");
}

}  // namespace synapse
