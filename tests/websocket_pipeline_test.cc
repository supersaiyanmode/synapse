#include <gtest/gtest.h>
#include <synapse/mux.h>
#include <synapse/pipeline.h>

#include <chrono>
#include <deque>
#include <future>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

namespace synapse {

struct ConnectionContext {
  std::string auth;
  int request_counter = 0;
};

struct StringConverter {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next, Respond) {
    next(std::string(data.begin(), data.end()));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token, std::string res,
                            Next next) {
    next(std::vector<uint8_t>{res.begin(), res.end()});
  }
};

struct DataExtractor {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token, std::string data,
                          Next next, Respond respond) {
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

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token, std::string res,
                            Next next) {
    next("data:" + res);
  }
};

struct RequestTracker {
  struct MessageContext {
    int request_id = 0;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token, std::string data,
                          Next next, Respond respond) {
    auto& msg_ctx = pipeline->template get_message_state<RequestTracker>(token);
    msg_ctx.request_id = ++pipeline->global_ctx()->request_counter;
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token, std::string res,
                            Next next) {
    auto& msg_ctx = pipeline->template get_message_state<RequestTracker>(token);
    next(res + " (req#" + std::to_string(msg_ctx.request_id) + ")");
  }
};

struct Auth {
  struct SessionContext {
    bool auth_done = false;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token, std::string data,
                          Next next, Respond respond) {
    auto& session = pipeline->template get_session_state<Auth>();
    if (session.auth_done) {
      next(std::move(data));
      return;
    }
    if (data == pipeline->global_ctx()->auth) {
      session.auth_done = true;
      respond(std::string("auth_ok"));
      return;
    } else {
      respond(std::string("bad_auth"));
      return;
    }
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token, std::string res,
                            Next next) {
    next(std::move(res));
  }
};

class PipelineClientHandler
    : public PipelineHandler<PipelineClientHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter> {
 public:
  using ContextType = ConnectionContext;
  PipelineClientHandler(std::function<void(std::vector<uint8_t>)> out)
      : PipelineHandler<PipelineClientHandler, ConnectionContext,
                        std::vector<uint8_t>, StringConverter>(
            &owned_ctx_, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::string msg, Respond) {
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
  ConnectionContext owned_ctx_;
};

class TestPipelineHandler
    : public PipelineHandler<TestPipelineHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter,
                             DataExtractor, RequestTracker, Auth> {
 public:
  using ContextType = ConnectionContext;
  TestPipelineHandler(std::function<void(std::vector<uint8_t>)> out)
      : PipelineHandler<TestPipelineHandler, ConnectionContext,
                        std::vector<uint8_t>, StringConverter, DataExtractor,
                        RequestTracker, Auth>(&owned_ctx_, std::move(out)) {
    owned_ctx_.auth = "secret123";
  }

  template <typename Respond>
  void handle(uint64_t token, std::string data, Respond respond) {
    respond(std::move(data) + "!!");
  }

 private:
  ConnectionContext owned_ctx_;
};

class PipelineIntegrationTest : public ::testing::Test {};

TEST_F(PipelineIntegrationTest, InterceptAtExtractor) {
  std::string response_str;
  TestPipelineHandler handler([&response_str](std::vector<uint8_t> data) {
    response_str = std::string(data.begin(), data.end());
  });

  std::string input = "bad_format";
  handler.on_data(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "error:bad_format");
}

TEST_F(PipelineIntegrationTest, InterceptAtAuth) {
  std::string response_str;
  TestPipelineHandler handler([&response_str](std::vector<uint8_t> data) {
    response_str = std::string(data.begin(), data.end());
  });

  std::string input = "data:wrong";
  handler.on_data(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "data:bad_auth (req#1)");
}

TEST_F(PipelineIntegrationTest, SuccessfulAuth) {
  std::string response_str;
  TestPipelineHandler handler([&response_str](std::vector<uint8_t> data) {
    response_str = std::string(data.begin(), data.end());
  });

  std::string input = "data:secret123";
  handler.on_data(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "data:auth_ok (req#1)");
}

TEST_F(PipelineIntegrationTest, FullFlowAfterAuth) {
  std::vector<std::string> responses;
  TestPipelineHandler handler([&responses](std::vector<uint8_t> data) {
    responses.push_back(std::string(data.begin(), data.end()));
  });

  std::string input1 = "data:secret123";
  handler.on_data(0, std::vector<uint8_t>(input1.begin(), input1.end()));
  ASSERT_EQ(responses.size(), 1);
  EXPECT_EQ(responses[0], "data:auth_ok (req#1)");

  std::string input2 = "data:hello";
  handler.on_data(0, std::vector<uint8_t>(input2.begin(), input2.end()));
  ASSERT_EQ(responses.size(), 2);
  EXPECT_EQ(responses[1], "data:hello!! (req#2)");

  std::string input3 = "data:world";
  handler.on_data(0, std::vector<uint8_t>(input3.begin(), input3.end()));
  ASSERT_EQ(responses.size(), 3);
  EXPECT_EQ(responses[2], "data:world!! (req#3)");
}

struct HandlerA {
  template <typename Respond>
  void handle(ConnectionContext*, std::string data, Respond respond) {
    respond(data + " -> Route A");
  }
};

struct HandlerB {
  template <typename Respond>
  void handle(ConnectionContext*, std::string data, Respond respond) {
    respond(data + " -> Route B");
  }
};

struct ByteExtractor {
  static std::pair<uint8_t, std::string> extract(std::vector<uint8_t> data) {
    if (data.empty()) return {0, ""};
    uint8_t key = data[0];
    std::string payload(data.begin() + 1, data.end());
    return {key, payload};
  }
};

struct ByteReattacher {
  static std::vector<uint8_t> reattach(uint8_t key, std::string res) {
    std::vector<uint8_t> out;
    out.push_back(key);
    out.insert(out.end(), res.begin(), res.end());
    return out;
  }
};

struct MuxErrorGenerator {
  static std::vector<uint8_t> generate(uint8_t key) {
    std::string err = "error:invalid_route";
    return std::vector<uint8_t>(err.begin(), err.end());
  }
};

class MuxPipelineHandler
    : public PipelineHandler<
          MuxPipelineHandler, ConnectionContext, std::vector<uint8_t>,
          Router<ByteExtractor, ByteReattacher, MuxErrorGenerator,
                 Route<1, HandlerA>, Route<2, HandlerB>>> {
 public:
  using ContextType = ConnectionContext;
  MuxPipelineHandler(std::function<void(std::vector<uint8_t>)> out)
      : PipelineHandler<MuxPipelineHandler, ConnectionContext,
                        std::vector<uint8_t>,
                        Router<ByteExtractor, ByteReattacher, MuxErrorGenerator,
                               Route<1, HandlerA>, Route<2, HandlerB>>>(
            &owned_ctx_, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }

 private:
  ConnectionContext owned_ctx_;
};

TEST_F(PipelineIntegrationTest, MuxRouteA) {
  std::vector<uint8_t> response;
  MuxPipelineHandler handler(
      [&response](std::vector<uint8_t> data) { response = data; });

  std::vector<uint8_t> input = {1, 'h', 'e', 'l', 'l', 'o'};
  handler.on_data(0, std::move(input));

  ASSERT_FALSE(response.empty());
  EXPECT_EQ(response[0], 1);
  std::string response_payload(response.begin() + 1, response.end());
  EXPECT_EQ(response_payload, "hello -> Route A");
}

TEST_F(PipelineIntegrationTest, MuxRouteB) {
  std::vector<uint8_t> response;
  MuxPipelineHandler handler(
      [&response](std::vector<uint8_t> data) { response = data; });

  std::vector<uint8_t> input = {2, 'w', 'o', 'r', 'l', 'd'};
  handler.on_data(0, std::move(input));

  ASSERT_FALSE(response.empty());
  EXPECT_EQ(response[0], 2);
  std::string response_payload(response.begin() + 1, response.end());
  EXPECT_EQ(response_payload, "world -> Route B");
}

TEST_F(PipelineIntegrationTest, MuxInvalidRoute) {
  std::vector<uint8_t> response;
  MuxPipelineHandler handler(
      [&response](std::vector<uint8_t> data) { response = data; });

  std::vector<uint8_t> input = {99, 't', 'e', 's', 't'};
  handler.on_data(0, std::move(input));

  std::string response_str(response.begin(), response.end());
  EXPECT_EQ(response_str, "error:invalid_route");
}

class GetLocalCtxHandler
    : public PipelineHandler<GetLocalCtxHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter,
                             RequestTracker> {
 public:
  using ContextType = ConnectionContext;
  GetLocalCtxHandler(ConnectionContext* ctx,
                     std::function<void(std::vector<uint8_t>)> out)
      : PipelineHandler<GetLocalCtxHandler, ConnectionContext,
                        std::vector<uint8_t>, StringConverter, RequestTracker>(
            ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::string data, Respond respond) {
    int req_id =
        this->template get_message_state<RequestTracker>(token).request_id;
    respond(data + " [req_id=" + std::to_string(req_id) + "]");
  }
};

TEST_F(PipelineIntegrationTest, GetLocalContextFromHandler) {
  std::vector<uint8_t> response;
  ConnectionContext conn_ctx;
  GetLocalCtxHandler handler(
      &conn_ctx, [&response](std::vector<uint8_t> data) { response = data; });

  std::vector<uint8_t> input = {'t', 'e', 's', 't'};
  handler.on_data(0, std::move(input));

  ASSERT_FALSE(response.empty());
  std::string response_payload(response.begin(), response.end());
  EXPECT_EQ(response_payload, "test [req_id=1] (req#1)");
}

TEST_F(PipelineIntegrationTest, GetMiddlewareState) {
  std::vector<uint8_t> response;
  TestPipelineHandler handler(
      [&response](std::vector<uint8_t> data) { response = data; });

  // Verify that auth starts out as not done
  EXPECT_FALSE(handler.get_session_state<Auth>().auth_done);
  EXPECT_FALSE(handler.get_session_state<3>().auth_done);

  // Send bad auth
  std::string bad_str = "data:bad";
  std::vector<uint8_t> bad_auth(bad_str.begin(), bad_str.end());
  handler.on_data(0, std::move(bad_auth));
  EXPECT_FALSE(handler.get_session_state<Auth>().auth_done);

  // Send correct auth
  std::string correct_str = "data:secret123";
  std::vector<uint8_t> correct_auth(correct_str.begin(), correct_str.end());
  handler.on_data(0, std::move(correct_auth));

  // Verify state changed inside Auth middleware
  EXPECT_TRUE(handler.get_session_state<Auth>().auth_done);
  EXPECT_TRUE(handler.get_session_state<3>().auth_done);
}

}  // namespace synapse
