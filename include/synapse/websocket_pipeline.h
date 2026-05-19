#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/websocket.h>

#include <tuple>
#include <utility>

namespace synapse {

namespace impl {

template <size_t Index = 0, typename... Steps, typename Input, typename FinalCb>
void execute_pipeline(WebSocketConnection conn, std::tuple<Steps...>& steps,
                      Input&& input, FinalCb&& final_cb) {
  if constexpr (Index < sizeof...(Steps)) {
    std::get<Index>(steps)(
        conn, std::forward<Input>(input),
        [conn, &steps,
         final_cb = std::forward<FinalCb>(final_cb)](auto&& next_input) mutable {
          execute_pipeline<Index + 1>(
              conn, steps, std::forward<decltype(next_input)>(next_input),
              std::move(final_cb));
        });
  } else {
    final_cb(std::forward<Input>(input));
  }
}

}  // namespace impl

template <typename... Steps>
class PipelineHandler : public WebSocketConnectionHandler {
 public:
  explicit PipelineHandler(WebSocketConnection conn)
      : WebSocketConnectionHandler(std::move(conn)),
        steps_() {}

  void on_data(std::vector<uint8_t> data) override {
    impl::execute_pipeline(conn_, steps_, std::move(data),
                             [](auto&&) {});
  }

 private:
  std::tuple<Steps...> steps_;
};

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
