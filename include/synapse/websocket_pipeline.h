#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/websocket.h>

#include <tuple>
#include <utility>

namespace synapse {

namespace impl {

template <size_t Index = 0, typename Context, typename... Steps, typename Input,
          typename FinalCb>
void execute_pipeline(WebSocketConnection conn, Context* ctx,
                      std::tuple<Steps...>& steps, Input&& input,
                      FinalCb&& final_cb) {
  if constexpr (Index < sizeof...(Steps)) {
    std::get<Index>(steps)(
        conn, ctx, std::forward<Input>(input),
        [conn, ctx, &steps,
         final_cb = std::forward<FinalCb>(final_cb)](auto&& next_input) mutable {
          execute_pipeline<Index + 1>(
              conn, ctx, steps, std::forward<decltype(next_input)>(next_input),
              std::move(final_cb));
        });
  } else {
    final_cb(std::forward<Input>(input));
  }
}

}  // namespace impl

template <typename Context, typename... Steps>
class PipelineHandler : public WebSocketConnectionHandler {
 public:
  explicit PipelineHandler(WebSocketConnection conn, Context* ctx)
      : WebSocketConnectionHandler(std::move(conn)), ctx_(ctx), steps_() {}

  void on_data(std::vector<uint8_t> data) override {
    impl::execute_pipeline(conn_, ctx_, steps_, std::move(data),
                             [](auto&&) {});
  }

 private:
  Context* ctx_;
  std::tuple<Steps...> steps_;
};

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
