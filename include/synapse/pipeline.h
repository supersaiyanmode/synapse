#ifndef SYNAPSE_PIPELINE_H_
#define SYNAPSE_PIPELINE_H_

#include <functional>
#include <tuple>
#include <utility>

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

template <typename OutputType>
struct OuterAdapterMiddleware {
  template <typename Context, typename Input, typename Next, typename Respond>
  void preprocess_request(Context* ctx, Input&& data, Next next, Respond) {
    next(std::forward<Input>(data));
  }

  template <typename Context, typename Input, typename Next>
  void postprocess_response(Context* ctx, Input&& data, Next) {
    if (final_out) {
      final_out(std::forward<Input>(data));
    }
  }

  std::function<void(OutputType)> final_out;
};

}  // namespace impl

template <typename Derived, typename Context, typename OutputType,
          typename... Steps>
class PipelineHandler {
 public:
  using FullStepsTuple =
      std::tuple<impl::OuterAdapterMiddleware<OutputType>, Steps...,
                 impl::InnermostMiddleware<Derived>>;

  explicit PipelineHandler(Context* ctx,
                           std::function<void(OutputType)> final_out)
      : ctx_(ctx), steps_() {
    std::get<0>(steps_).final_out = std::move(final_out);
    std::get<sizeof...(Steps) + 1>(steps_).handler =
        static_cast<Derived*>(this);
  }

  template <typename Input>
  void on_data(Input&& data) {
    impl::forward<0>(ctx_, steps_, std::forward<Input>(data));
  }

  template <typename Input>
  void send_data(Input&& data) {
    impl::backward<static_cast<int>(sizeof...(Steps)) + 1>(
        ctx_, steps_, std::forward<Input>(data));
  }

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
};

}  // namespace synapse

#endif  // SYNAPSE_PIPELINE_H_
