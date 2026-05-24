#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <deque>
#include <future>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

#include "synapse_test_fixture.h"

namespace synapse {

struct ConnectionContext {
  std::string auth;
};

struct StringConverter {
  template <typename Next, typename Respond>
  void preprocess_request(ConnectionContext*, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::string(data.begin(), data.end()));
  }

  template <typename Next>
  void postprocess_response(ConnectionContext*, std::string res, Next next) {
    next(std::vector<uint8_t>{res.begin(), res.end()});
  }
};

struct DataExtractor {
  template <typename Next, typename Respond>
  void preprocess_request(ConnectionContext*, std::string data, Next next,
                          Respond respond) {
    size_t pos = data.find(':');

    if (pos == std::string::npos) {
      respond(std::string("error:bad_format"));
      return;
    }
    if (data.substr(0, pos) != "data") {
      respond(std::string("error:data_missing"));
      return;
    }

    next(data.substr(pos + 1));
  }

  template <typename Next>
  void postprocess_response(ConnectionContext*, std::string res, Next next) {
    next("data:" + res);
  }
};

struct Auth {
  template <typename Next, typename Respond>
  void preprocess_request(ConnectionContext* ctx, std::string data, Next next,
                          Respond respond) {
    if (auth_done) {
      next(std::move(data));
      return;
    }
    if (data == ctx->auth) {
      auth_done = true;
      respond(std::string("auth_ok"));
      return;
    } else {
      respond(std::string("bad_auth"));
      return;
    }
  }

  template <typename Next>
  void postprocess_response(ConnectionContext*, std::string res, Next next) {
    next(std::move(res));
  }

  bool auth_done = false;
};

class PipelineClientHandler : public WebSocketConnectionHandler {
 public:
  PipelineClientHandler(WebSocketConnection conn,
                        std::promise<PipelineClientHandler*>& pointer_promise)
      : WebSocketConnectionHandler(std::move(conn)) {
    pointer_promise.set_value(this);
  }

  void on_data(std::vector<uint8_t> data) override {
    std::string msg(data.begin(), data.end());
    std::lock_guard<std::mutex> lock(mutex_);
    if (promises_.empty()) {
      responses_.push_back(std::move(msg));
    } else {
      promises_.front()->set_value(std::move(msg));
      promises_.pop();
    }
  }

  void expect_response(std::shared_ptr<std::promise<std::string>> p) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (responses_.empty()) {
      promises_.push(p);
    } else {
      p->set_value(std::move(responses_.front()));
      responses_.pop_front();
    }
  }

 private:
  std::mutex mutex_;
  std::queue<std::shared_ptr<std::promise<std::string>>> promises_;
  std::deque<std::string> responses_;
};

class TestPipelineHandler
    : public PipelineHandler<TestPipelineHandler, ConnectionContext,
                             StringConverter, DataExtractor, Auth> {
 public:
  explicit TestPipelineHandler(WebSocketConnection conn)
      : PipelineHandler(std::move(conn), &owned_ctx_) {
    owned_ctx_.auth = "secret123";
  }

  template <typename Respond>
  void handle(std::string data, Respond respond) {
    respond(std::move(data) + "!!");
  }

 private:
  ConnectionContext owned_ctx_;
};

class PipelineIntegrationTest : public SynapseCommonFixture {
 protected:
  void SetUp() override {
    SynapseCommonFixture::SetUp();
    server_->register_handler(
        "/pipeline",
        std::make_unique<WebSocketController>([](WebSocketConnection conn) {
          return std::make_unique<TestPipelineHandler>(std::move(conn));
        }));
  }

  struct Connection {
    WebSocketConnection conn;
    PipelineClientHandler* handler;
  };

  Connection Connect() {
    auto pointer_promise =
        std::make_shared<std::promise<PipelineClientHandler*>>();
    auto pointer_future = pointer_promise->get_future();

    WebSocketConnection conn = new_connection(
        "/pipeline", [pointer_promise](WebSocketConnection conn) {
          return std::make_unique<PipelineClientHandler>(std::move(conn),
                                                         *pointer_promise);
        });

    if (pointer_future.wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
      return {WebSocketConnection(), nullptr};
    }

    return {std::move(conn), pointer_future.get()};
  }

  std::string Exchange(Connection& c, const std::string& input) {
    if (!c.handler) return "NO_HANDLER";

    auto promise = std::make_shared<std::promise<std::string>>();
    auto future = promise->get_future();

    c.handler->expect_response(promise);
    c.conn.send({input.begin(), input.end()});

    if (future.wait_for(std::chrono::seconds(10)) !=
        std::future_status::ready) {
      return "TIMEOUT_RESPONSE";
    }

    return future.get();
  }
};

TEST_F(PipelineIntegrationTest, InterceptAtExtractor) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);
  EXPECT_EQ(Exchange(c, "bad_format"), "error:bad_format");
}

TEST_F(PipelineIntegrationTest, InterceptAtAuth) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);
  EXPECT_EQ(Exchange(c, "data:wrong"), "data:bad_auth");
}

TEST_F(PipelineIntegrationTest, SuccessfulAuth) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);
  EXPECT_EQ(Exchange(c, "data:secret123"), "data:auth_ok");
}

TEST_F(PipelineIntegrationTest, FullFlowAfterAuth) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);

  EXPECT_EQ(Exchange(c, "data:secret123"), "data:auth_ok");
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  EXPECT_EQ(Exchange(c, "data:hello"), "data:hello!!");
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  EXPECT_EQ(Exchange(c, "data:world"), "data:world!!");
}

}  // namespace synapse
