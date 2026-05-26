#ifndef SYNAPSE_HTTP_PIPELINE_H_
#define SYNAPSE_HTTP_PIPELINE_H_

#include <synapse/http_server.h>
#include <synapse/pipeline.h>

#include <memory>
#include <tuple>
#include <utility>

namespace synapse {

namespace impl {

struct HTTPOutermostMiddleware {
  HTTPResponder respond_cb;

  template <typename Context, typename Input, typename Next, typename Respond>
  void preprocess_request(Context* ctx, Input&& data, Next next, Respond) {
    next(std::forward<Input>(data));
  }

  template <typename Context, typename Input, typename Next>
  void postprocess_response(Context* ctx, Input&& data, Next) {
    if (respond_cb) {
      respond_cb(std::forward<Input>(data));
    }
  }
};

}  // namespace impl

template <typename Derived, typename Context, typename... Steps>
class HTTPPipelineHandler : public HTTPController {
 public:
  using FullStepsTuple = std::tuple<impl::HTTPOutermostMiddleware, Steps...,
                                    impl::InnermostMiddleware<Derived>>;

  explicit HTTPPipelineHandler(Context* ctx) : ctx_(ctx) {
    std::get<sizeof...(Steps) + 1>(steps_).handler =
        static_cast<Derived*>(this);
  }

  virtual ~HTTPPipelineHandler() = default;

  void on_request(HTTPRequest req, HTTPResponder respond) override {
    std::get<0>(steps_).respond_cb = std::move(respond);
    impl::forward<0, Context, FullStepsTuple>(ctx_, steps_, std::move(req));
  }

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
};

template <typename Handler, typename Context>
HTTPAsyncHandler make_http_pipeline(Context* ctx) {
  return [ctx](HTTPRequest req, HTTPResponder respond) {
    auto pipeline = std::make_shared<Handler>(ctx);
    pipeline->on_request(
        std::move(req), [pipeline, respond = std::move(respond)](
                            HTTPResponse res) { respond(std::move(res)); });
  };
}

}  // namespace synapse

#endif  // SYNAPSE_HTTP_PIPELINE_H_
