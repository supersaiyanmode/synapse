/**
 * @file test_pipeline_lifecycle.cc
 * @brief Tests the on_pipeline_start lifecycle hook for middleware steps.
 *
 * Validates that:
 * 1. A step with on_pipeline_start gets called with a working respond functor.
 * 2. The respond functor correctly traverses the backward path.
 * 3. Steps without on_pipeline_start are silently skipped.
 * 4. Multiple steps with on_pipeline_start all get called in order.
 */

#include <gtest/gtest.h>
#define private public
#include <synapse/pipeline.h>
#undef private

#include <string>
#include <vector>

namespace synapse {
namespace {

struct LifecycleContext {
  std::string auth_token = "my_token";
};

struct PassthroughStep {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    next(std::move(data));
  }
};

struct StartAwareStep {
  struct SessionContext {
    bool started = false;
  };

  template <typename Pipeline, typename Respond>
  void on_pipeline_start(Pipeline* pipeline, uint64_t token, Respond respond) {
    auto& session = pipeline->template get_session_state<StartAwareStep>();
    session.started = true;

    std::string msg = "init:" + pipeline->global_ctx()->auth_token;
    respond(std::vector<uint8_t>(msg.begin(), msg.end()));
  }

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    next(std::move(data));
  }
};

struct TaggingStep {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    std::string s(data.begin(), data.end());
    s += "|tagged";
    next(std::vector<uint8_t>(s.begin(), s.end()));
  }
};

// Pipeline: TaggingStep -> StartAwareStep
// StartAwareStep's respond should flow backward through TaggingStep.
class LifecyclePipeline
    : public PipelineHandler<LifecyclePipeline, LifecycleContext,
                             std::vector<uint8_t>, TaggingStep,
                             StartAwareStep> {
 public:
  LifecyclePipeline(LifecycleContext* ctx,
                    std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }
};

class PipelineLifecycleTest : public ::testing::Test {};

TEST_F(PipelineLifecycleTest, StartCallsOnPipelineStart) {
  LifecycleContext ctx;
  std::string output;

  LifecyclePipeline pipeline(&ctx,
                             [&output](uint64_t, std::vector<uint8_t> data) {
                               output = std::string(data.begin(), data.end());
                             });

  pipeline.start();

  auto& session = pipeline.get_session_state<StartAwareStep>();
  EXPECT_TRUE(session.started);
}

TEST_F(PipelineLifecycleTest, StartRespondFlowsThroughBackwardPath) {
  LifecycleContext ctx;
  std::string output;

  LifecyclePipeline pipeline(&ctx,
                             [&output](uint64_t, std::vector<uint8_t> data) {
                               output = std::string(data.begin(), data.end());
                             });

  pipeline.start();

  // StartAwareStep responds with "init:my_token".
  // Backward path goes through TaggingStep (index 0) which appends "|tagged".
  EXPECT_EQ(output, "init:my_token|tagged");
}

// Pipeline with NO on_pipeline_start steps — start() is a no-op.
class NoLifecyclePipeline
    : public PipelineHandler<NoLifecyclePipeline, LifecycleContext,
                             std::vector<uint8_t>, PassthroughStep,
                             TaggingStep> {
 public:
  NoLifecyclePipeline(LifecycleContext* ctx,
                      std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }
};

TEST_F(PipelineLifecycleTest, StartIsNoOpWithoutHook) {
  LifecycleContext ctx;
  std::string output;

  NoLifecyclePipeline pipeline(&ctx,
                               [&output](uint64_t, std::vector<uint8_t> data) {
                                 output = std::string(data.begin(), data.end());
                               });

  pipeline.start();

  // No on_pipeline_start, so nothing should have been emitted.
  EXPECT_TRUE(output.empty());

  // Normal data flow still works.
  std::string msg = "hello";
  pipeline.on_data_impl(0, std::vector<uint8_t>(msg.begin(), msg.end()));
  EXPECT_EQ(output, "hello|tagged");
}

struct SecondStartStep {
  struct SessionContext {
    int start_order = 0;
  };

  template <typename Pipeline, typename Respond>
  void on_pipeline_start(Pipeline* pipeline, uint64_t token, Respond respond) {
    auto& session = pipeline->template get_session_state<SecondStartStep>();
    session.start_order = ++pipeline->global_ctx()->call_counter;
  }

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    next(std::move(data));
  }
};

struct FirstStartStep {
  struct SessionContext {
    int start_order = 0;
  };

  template <typename Pipeline, typename Respond>
  void on_pipeline_start(Pipeline* pipeline, uint64_t token, Respond respond) {
    auto& session = pipeline->template get_session_state<FirstStartStep>();
    session.start_order = ++pipeline->global_ctx()->call_counter;
  }

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    next(std::move(data));
  }
};

struct MultiStartContext {
  int call_counter = 0;
};

class MultiStartPipeline
    : public PipelineHandler<MultiStartPipeline, MultiStartContext,
                             std::vector<uint8_t>, FirstStartStep,
                             PassthroughStep, SecondStartStep> {
 public:
  MultiStartPipeline(MultiStartContext* ctx,
                     std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }
};

TEST_F(PipelineLifecycleTest, MultipleStartHooksCalledInOrder) {
  MultiStartContext ctx;
  MultiStartPipeline pipeline(&ctx, [](uint64_t, std::vector<uint8_t>) {});

  pipeline.start();

  auto& first = pipeline.get_session_state<FirstStartStep>();
  auto& second = pipeline.get_session_state<SecondStartStep>();

  EXPECT_EQ(first.start_order, 1);
  EXPECT_EQ(second.start_order, 2);
}

struct StopAwareStep {
  template <typename Pipeline>
  void on_pipeline_stop(Pipeline* pipeline, uint64_t token) {
    pipeline->global_ctx()->auth_token = "stopped";
  }

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline*, uint64_t, std::vector<uint8_t> data,
                          Next next, Respond) {
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline*, uint64_t, std::vector<uint8_t> data,
                            Next next) {
    next(std::move(data));
  }
};

class StopPipeline
    : public PipelineHandler<StopPipeline, LifecycleContext,
                             std::vector<uint8_t>, StopAwareStep> {
 public:
  StopPipeline(LifecycleContext* ctx,
               std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }
};

TEST_F(PipelineLifecycleTest, DestructorCallsOnPipelineStop) {
  LifecycleContext ctx;
  ctx.auth_token = "running";

  {
    StopPipeline pipeline(&ctx, [](uint64_t, std::vector<uint8_t>) {});
    // When pipeline goes out of scope, destructor should call stop()
  }

  EXPECT_EQ(ctx.auth_token, "stopped");
}

TEST_F(PipelineLifecycleTest, ExplicitStopCallsOnPipelineStop) {
  LifecycleContext ctx;
  ctx.auth_token = "running";

  StopPipeline pipeline(&ctx, [](uint64_t, std::vector<uint8_t>) {});
  pipeline.stop();
  EXPECT_EQ(ctx.auth_token, "stopped");
}

}  // namespace
}  // namespace synapse
