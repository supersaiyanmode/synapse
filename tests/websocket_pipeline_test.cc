#include <gtest/gtest.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <vector>

namespace synapse {

struct ParserStep {
  template <typename Next>
  void operator()(WebSocketConnection, std::vector<uint8_t> data, Next next) {
    next(std::string(data.begin(), data.end()));
  }
};

struct Step1 {
  template <typename Next>
  void operator()(WebSocketConnection conn, std::string data, Next next) {
    if (data == "1") {
      std::string resp = "Step1";
      conn.send({resp.begin(), resp.end()});
      return;
    }
    next(std::move(data));
  }
};

struct Step2 {
  template <typename Next>
  void operator()(WebSocketConnection conn, std::string data, Next next) {
    if (data == "2") {
      std::string resp = "Step2";
      conn.send({resp.begin(), resp.end()});
      return;
    }
    next(std::move(data));
  }
};

struct Step3 {
  template <typename Next>
  void operator()(WebSocketConnection conn, std::string data, Next next) {
    conn.send({data.begin(), data.end()});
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

static constexpr int kTestPort = 40789;

class PipelineIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    server_ = std::make_unique<HTTPServer>(&scheduler_, kTestPort);
    server_->register_handler(
        "/pipeline", std::make_unique<WebSocketController>(
                         [](WebSocketConnection conn) {
                           return std::make_unique<
                               PipelineHandler<ParserStep, Step1, Step2, Step3>>(
                               std::move(conn));
                         }));
  }

  std::string Exchange(const std::string& input) {
    std::promise<std::string> promise;
    auto future = promise.get_future();
    std::promise<void> connect_promise;
    auto connect_future = connect_promise.get_future();

    std::string url = "ws://localhost:" + std::to_string(kTestPort) + "/pipeline";
    WebSocketConnection conn = open_websocket(
        &scheduler_, url,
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

  ThreadedScheduler scheduler_;
  std::unique_ptr<HTTPServer> server_;
};

TEST_F(PipelineIntegrationTest, Step1Intercepts) {
  EXPECT_EQ(Exchange("1"), "Step1");
}

TEST_F(PipelineIntegrationTest, Step2Intercepts) {
  EXPECT_EQ(Exchange("2"), "Step2");
}

TEST_F(PipelineIntegrationTest, Step3FallbackThree) {
  EXPECT_EQ(Exchange("3"), "3");
}

TEST_F(PipelineIntegrationTest, Step3FallbackHello) {
  EXPECT_EQ(Exchange("hello"), "hello");
}

}  // namespace synapse
