/**
 * @file test_basic_pipeline.cc
 * @brief Tests basic flows and middleware interceptions in a standard pipeline.
 *
 * Common Setup:
 * - ConnectionContext: stores auth token ("secret123") and request_counter.
 * - TestPipelineHandler: uses a pipeline composed of:
 *   1. StringConverter: Converts binary payload to std::string and back.
 *   2. DataExtractor: Validates "data:" prefix and extracts content, returning
 * "error:bad_format" or "error:data_missing" on failure.
 *   3. RequestTracker: Tracks individual message request IDs.
 *   4. Auth: Session-scoped authentication. Rejects with "bad_auth" or allows
 * subsequent requests.
 */

#include <gtest/gtest.h>
#define private public
#include <synapse/pipeline.h>
#undef private

#include <string>
#include <vector>

namespace synapse {
namespace {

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

class TestPipelineHandler
    : public PipelineHandler<TestPipelineHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter,
                             DataExtractor, RequestTracker, Auth> {
 public:
  using ContextType = ConnectionContext;
  TestPipelineHandler(std::function<void(uint64_t, std::vector<uint8_t>)> out)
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
  TestPipelineHandler handler(
      [&response_str](uint64_t, std::vector<uint8_t> data) {
        response_str = std::string(data.begin(), data.end());
      });

  std::string input = "bad_format";
  handler.on_data_impl(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "error:bad_format");
}

TEST_F(PipelineIntegrationTest, InterceptAtAuth) {
  std::string response_str;
  TestPipelineHandler handler(
      [&response_str](uint64_t, std::vector<uint8_t> data) {
        response_str = std::string(data.begin(), data.end());
      });

  std::string input = "data:wrong";
  handler.on_data_impl(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "data:bad_auth (req#1)");
}

TEST_F(PipelineIntegrationTest, SuccessfulAuth) {
  std::string response_str;
  TestPipelineHandler handler(
      [&response_str](uint64_t, std::vector<uint8_t> data) {
        response_str = std::string(data.begin(), data.end());
      });

  std::string input = "data:secret123";
  handler.on_data_impl(0, std::vector<uint8_t>(input.begin(), input.end()));
  EXPECT_EQ(response_str, "data:auth_ok (req#1)");
}

TEST_F(PipelineIntegrationTest, FullFlowAfterAuth) {
  std::vector<std::string> responses;
  TestPipelineHandler handler(
      [&responses](uint64_t, std::vector<uint8_t> data) {
        responses.push_back(std::string(data.begin(), data.end()));
      });

  std::string input1 = "data:secret123";
  handler.on_data_impl(0, std::vector<uint8_t>(input1.begin(), input1.end()));
  ASSERT_EQ(responses.size(), 1);
  EXPECT_EQ(responses[0], "data:auth_ok (req#1)");

  std::string input2 = "data:hello";
  handler.on_data_impl(0, std::vector<uint8_t>(input2.begin(), input2.end()));
  ASSERT_EQ(responses.size(), 2);
  EXPECT_EQ(responses[1], "data:hello!! (req#2)");

  std::string input3 = "data:world";
  handler.on_data_impl(0, std::vector<uint8_t>(input3.begin(), input3.end()));
  ASSERT_EQ(responses.size(), 3);
  EXPECT_EQ(responses[2], "data:world!! (req#3)");
}

}  // namespace
}  // namespace synapse
