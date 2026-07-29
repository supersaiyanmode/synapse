/**
 * @file test_context_in_pipeline.cc
 * @brief Tests how different middlewares and handlers query, share, and
 * retrieve contexts.
 *
 * Common Setup:
 * - ConnectionContext: shared workspace context for tracking requests.
 * - GetLocalCtxHandler / TestPipelineHandler: allows accessing session state
 * and message state.
 * - Middlewares:
 *   1. StringConverter: converts binary payload to string and back.
 *   2. RequestTracker: Tracks per-message request ID.
 *   3. Auth: Session-scoped authentication.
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

class GetLocalCtxHandler
    : public PipelineHandler<GetLocalCtxHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter,
                             RequestTracker> {
 public:
  using ContextType = ConnectionContext;
  GetLocalCtxHandler(ConnectionContext* ctx,
                     std::function<void(uint64_t, std::vector<uint8_t>)> out)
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

class TestPipelineHandler
    : public PipelineHandler<TestPipelineHandler, ConnectionContext,
                             std::vector<uint8_t>, StringConverter,
                             RequestTracker, Auth> {
 public:
  using ContextType = ConnectionContext;
  TestPipelineHandler(ConnectionContext* ctx,
                      std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler<TestPipelineHandler, ConnectionContext,
                        std::vector<uint8_t>, StringConverter, RequestTracker,
                        Auth>(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::string data, Respond respond) {
    respond(std::move(data) + "!!");
  }
};

class PipelineContextTest : public ::testing::Test {};

TEST_F(PipelineContextTest, GetLocalContextFromHandler) {
  std::vector<uint8_t> response;
  ConnectionContext conn_ctx;
  GetLocalCtxHandler handler(
      &conn_ctx,
      [&response](uint64_t, std::vector<uint8_t> data) { response = data; });

  std::vector<uint8_t> input = {'t', 'e', 's', 't'};
  handler.on_data_impl(0, std::move(input));

  ASSERT_FALSE(response.empty());
  std::string response_payload(response.begin(), response.end());
  EXPECT_EQ(response_payload, "test [req_id=1] (req#1)");
}

TEST_F(PipelineContextTest, GetMiddlewareState) {
  std::vector<uint8_t> response;
  ConnectionContext conn_ctx;
  conn_ctx.auth = "secret123";
  TestPipelineHandler handler(
      &conn_ctx,
      [&response](uint64_t, std::vector<uint8_t> data) { response = data; });

  // Verify that auth starts out as not done (by type and by index)
  EXPECT_FALSE(handler.get_session_state<Auth>().auth_done);
  EXPECT_FALSE(handler.get_session_state<2>().auth_done);

  // Send bad auth
  std::string bad_str = "bad";
  std::vector<uint8_t> bad_auth(bad_str.begin(), bad_str.end());
  handler.on_data_impl(0, std::move(bad_auth));
  EXPECT_FALSE(handler.get_session_state<Auth>().auth_done);

  // Send correct auth
  std::string correct_str = "secret123";
  std::vector<uint8_t> correct_auth(correct_str.begin(), correct_str.end());
  handler.on_data_impl(0, std::move(correct_auth));

  // Verify state changed inside Auth middleware
  EXPECT_TRUE(handler.get_session_state<Auth>().auth_done);
  EXPECT_TRUE(handler.get_session_state<2>().auth_done);
}

}  // namespace
}  // namespace synapse
