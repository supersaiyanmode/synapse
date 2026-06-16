#ifndef SYNAPSE_PIPELINE_H_
#define SYNAPSE_PIPELINE_H_

#include <functional>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace synapse {
namespace impl {

template <int Index, typename Context, typename Tuple, typename ResInput,
          typename FinalRespond>
void backward_impl(Context* ctx, Tuple& steps, ResInput&& input,
                   std::shared_ptr<FinalRespond> final_respond);

template <size_t Index = 0, typename Context, typename Tuple, typename Input,
          typename FinalRespond>
void forward_impl(Context* ctx, Tuple& steps, Input&& input,
                  std::shared_ptr<FinalRespond> final_respond) {
  if constexpr (Index < std::tuple_size_v<Tuple>) {
    auto next = [ctx, &steps, final_respond](auto&& next_input) mutable {
      forward_impl<Index + 1>(ctx, steps,
                              std::forward<decltype(next_input)>(next_input),
                              std::move(final_respond));
    };

    auto respond = [ctx, &steps, final_respond](auto&& resp_input) mutable {
      backward_impl<static_cast<int>(Index) - 1>(
          ctx, steps, std::forward<decltype(resp_input)>(resp_input),
          std::move(final_respond));
    };

    std::get<Index>(steps).preprocess_request(
        ctx, std::forward<Input>(input), std::move(next), std::move(respond));
  }
}

template <int Index, typename Context, typename Tuple, typename ResInput,
          typename FinalRespond>
void backward_impl(Context* ctx, Tuple& steps, ResInput&& input,
                   std::shared_ptr<FinalRespond> final_respond) {
  if constexpr (Index >= 0) {
    auto next = [ctx, &steps, final_respond](auto&& res_output) mutable {
      backward_impl<Index - 1>(ctx, steps,
                               std::forward<decltype(res_output)>(res_output),
                               std::move(final_respond));
    };
    std::get<Index>(steps).postprocess_response(
        ctx, std::forward<ResInput>(input), std::move(next));
  } else {
    (*final_respond)(std::forward<ResInput>(input));
  }
}

template <size_t Index = 0, typename Context, typename Tuple, typename Input,
          typename FinalRespond>
void forward(Context* ctx, Tuple& steps, Input&& input,
             FinalRespond&& final_respond) {
  auto shared_respond = std::make_shared<std::decay_t<FinalRespond>>(
      std::forward<FinalRespond>(final_respond));
  forward_impl<Index>(ctx, steps, std::forward<Input>(input),
                      std::move(shared_respond));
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

}  // namespace impl

template <typename Derived, typename Context, typename OutputType,
          typename... Steps>
class PipelineHandler {
 public:
  using FullStepsTuple =
      std::tuple<Steps..., impl::InnermostMiddleware<Derived>>;

  explicit PipelineHandler(Context* ctx,
                           std::function<void(OutputType)> final_out)
      : ctx_(ctx), steps_(), final_out_(std::move(final_out)) {
    std::get<sizeof...(Steps)>(steps_).handler = static_cast<Derived*>(this);
  }

  template <typename Input>
  void on_data(Input&& data) {
    auto final_respond = [this](auto&& response_data) {
      if (final_out_) {
        final_out_(std::forward<decltype(response_data)>(response_data));
      }
    };
    impl::forward<0>(ctx_, steps_, std::forward<Input>(data),
                     std::move(final_respond));
  }

  template <typename Input>
  void send_data(Input&& data) {
    auto final_respond = [this](auto&& response_data) {
      if (final_out_) {
        final_out_(std::forward<decltype(response_data)>(response_data));
      }
    };
    auto shared_respond =
        std::make_shared<std::decay_t<decltype(final_respond)>>(
            std::move(final_respond));
    impl::backward_impl<static_cast<int>(sizeof...(Steps))>(
        ctx_, steps_, std::forward<Input>(data), std::move(shared_respond));
  }

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
  std::function<void(OutputType)> final_out_;
};

}  // namespace synapse

#endif  // SYNAPSE_PIPELINE_H_
