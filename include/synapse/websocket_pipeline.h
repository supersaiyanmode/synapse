#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/websocket.h>

#include <functional>
#include <tuple>
#include <utility>
#include <vector>

namespace synapse {

namespace impl {

template <int Index, typename Context, typename Tuple, typename ResInput>
void backward(Context* ctx, Tuple& steps, ResInput&& input);

template <size_t Index = 0, typename Context, typename Tuple, typename Input>
void forward(Context* ctx, Tuple& steps, Input&& input) {
  if constexpr (Index < std::tuple_size_v<Tuple>) {
    auto next = [ctx, &steps](auto&& next_input) mutable {
      forward<Index + 1>(ctx, steps,
                         std::forward<decltype(next_input)>(next_input));
    };

    auto respond = [ctx, &steps](auto&& resp_input) mutable {
      backward<static_cast<int>(Index) - 1>(
          ctx, steps, std::forward<decltype(resp_input)>(resp_input));
    };

    std::get<Index>(steps).preprocess_request(
        ctx, std::forward<Input>(input), std::move(next), std::move(respond));
  }
}

template <int Index, typename Context, typename Tuple, typename ResInput>
void backward(Context* ctx, Tuple& steps, ResInput&& input) {
  if constexpr (Index >= 0) {
    auto next = [ctx, &steps](auto&& res_output) mutable {
      backward<Index - 1>(ctx, steps,
                          std::forward<decltype(res_output)>(res_output));
    };
    std::get<Index>(steps).postprocess_response(
        ctx, std::forward<ResInput>(input), std::move(next));
  }
}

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

template <typename Handler>
struct InnermostMiddleware {
  template <typename Context, typename Input, typename Next, typename Respond>
  void preprocess_request(Context* ctx, Input&& data, Next, Respond respond) {
    handler->handle(std::forward<Input>(data), std::move(respond));
  }

  template <typename Context, typename Input, typename Next>
  void postprocess_response(Context* ctx, Input&& data, Next next) {
    next(std::forward<Input>(data));
  }

  Handler* handler;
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

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
};

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
