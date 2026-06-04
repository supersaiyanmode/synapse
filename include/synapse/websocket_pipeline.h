#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/pipeline.h>
#include <synapse/websocket.h>

#include <vector>

namespace synapse {
namespace impl {

struct OutermostMiddleware {
  template <typename Context, typename Input, typename Next, typename Respond>
  void preprocess_request(Context* ctx, Input&& data, Next next, Respond) {
    next(std::forward<Input>(data));
  }

  template <typename Context, typename Input, typename Next>
  void postprocess_response(Context* ctx, Input&& data, Next) {
    std::vector<uint8_t> bytes(data.begin(), data.end());
    conn->send(std::move(bytes));
  }

  WebSocketConnection* conn;
};

}  // namespace impl

template <typename Derived, typename Context, typename... Steps>
class PipelineHandler : public WebSocketConnectionHandler {
 public:
  using FullStepsTuple = std::tuple<impl::OutermostMiddleware, Steps...,
                                    impl::InnermostMiddleware<Derived>>;

  explicit PipelineHandler(WebSocketConnection conn, Context* ctx)
      : WebSocketConnectionHandler(std::move(conn)), ctx_(ctx), steps_() {
    std::get<0>(steps_).conn = &conn_;
    std::get<sizeof...(Steps) + 1>(steps_).handler =
        static_cast<Derived*>(this);
  }

  void on_data(std::vector<uint8_t> data) override {
    impl::forward<0, Context, FullStepsTuple>(ctx_, steps_, std::move(data));
  }

  template <typename Input>
  void send_data(Input&& data) {
    impl::backward<sizeof...(Steps) + 1, Context, FullStepsTuple>(
        ctx_, steps_, std::forward<Input>(data));
  }

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
};

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
