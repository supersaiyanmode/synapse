#ifndef SYNAPSE_PIPELINE_H_
#define SYNAPSE_PIPELINE_H_

#include <functional>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace synapse {
namespace impl {

struct EmptyContext {};

template <typename T, typename = void>
struct GetLocalContext {
  using type = EmptyContext;
};

template <typename T>
struct GetLocalContext<T, std::void_t<typename T::LocalContext>> {
  using type = typename T::LocalContext;
};

template <typename T>
using LocalContextOf = typename GetLocalContext<T>::type;

template <typename Tuple>
struct GetPipelineLocalContext;

template <typename... T>
struct GetPipelineLocalContext<std::tuple<T...>> {
  using type = std::tuple<LocalContextOf<T>...>;
};

template <typename Tuple>
using PipelineLocalContextOf = typename GetPipelineLocalContext<Tuple>::type;

template <typename Step, typename Context, typename LocalCtx, typename Input,
          typename Next, typename Respond>
void call_preprocess(Step& step, Context* ctx, LocalCtx& local_ctx,
                     Input&& input, Next&& next, Respond&& respond) {
  if constexpr (!std::is_same_v<LocalCtx, EmptyContext>) {
    step.preprocess_request(ctx, local_ctx, std::forward<Input>(input),
                            std::forward<Next>(next),
                            std::forward<Respond>(respond));
  } else {
    step.preprocess_request(ctx, std::forward<Input>(input),
                            std::forward<Next>(next),
                            std::forward<Respond>(respond));
  }
}

template <typename Step, typename Context, typename LocalCtx, typename Input,
          typename Next>
void call_postprocess(Step& step, Context* ctx, LocalCtx& local_ctx,
                      Input&& input, Next&& next) {
  if constexpr (!std::is_same_v<LocalCtx, EmptyContext>) {
    step.postprocess_response(ctx, local_ctx, std::forward<Input>(input),
                              std::forward<Next>(next));
  } else {
    step.postprocess_response(ctx, std::forward<Input>(input),
                              std::forward<Next>(next));
  }
}

template <int Index, typename Context, typename Tuple, typename LocalCtx,
          typename FinalRespond, typename ResInput>
void backward_impl(Context* ctx, Tuple& steps,
                   std::shared_ptr<LocalCtx> local_ctx,
                   std::shared_ptr<FinalRespond> final_respond,
                   ResInput&& input);

template <size_t Index = 0, typename Context, typename Tuple, typename LocalCtx,
          typename FinalRespond, typename Input>
void forward_impl(Context* ctx, Tuple& steps,
                  std::shared_ptr<LocalCtx> local_ctx,
                  std::shared_ptr<FinalRespond> final_respond, Input&& input) {
  if constexpr (Index < std::tuple_size_v<Tuple>) {
    auto next = [ctx, &steps, local_ctx,
                 final_respond](auto&& next_input) mutable {
      forward_impl<Index + 1>(ctx, steps, local_ctx, final_respond,
                              std::forward<decltype(next_input)>(next_input));
    };

    auto respond = [ctx, &steps, local_ctx,
                    final_respond](auto&& resp_input) mutable {
      backward_impl<static_cast<int>(Index) - 1>(
          ctx, steps, local_ctx, final_respond,
          std::forward<decltype(resp_input)>(resp_input));
    };

    call_preprocess(std::get<Index>(steps), ctx, std::get<Index>(*local_ctx),
                    std::forward<Input>(input), std::move(next),
                    std::move(respond));
  }
}

template <int Index, typename Context, typename Tuple, typename LocalCtx,
          typename FinalRespond, typename ResInput>
void backward_impl(Context* ctx, Tuple& steps,
                   std::shared_ptr<LocalCtx> local_ctx,
                   std::shared_ptr<FinalRespond> final_respond,
                   ResInput&& input) {
  if constexpr (Index >= 0) {
    auto next = [ctx, &steps, local_ctx,
                 final_respond](auto&& res_output) mutable {
      backward_impl<Index - 1>(ctx, steps, local_ctx, final_respond,
                               std::forward<decltype(res_output)>(res_output));
    };
    call_postprocess(std::get<Index>(steps), ctx, std::get<Index>(*local_ctx),
                     std::forward<ResInput>(input), std::move(next));
  } else {
    (*final_respond)(std::forward<ResInput>(input));
  }
}

template <size_t Index = 0, typename Context, typename Tuple, typename Input,
          typename FinalRespond>
void forward(Context* ctx, Tuple& steps, Input&& input,
             FinalRespond&& final_respond) {
  using LocalCtxTuple = PipelineLocalContextOf<Tuple>;
  auto local_ctx = std::make_shared<LocalCtxTuple>();
  auto shared_respond = std::make_shared<std::decay_t<FinalRespond>>(
      std::forward<FinalRespond>(final_respond));
  forward_impl<Index>(ctx, steps, std::move(local_ctx),
                      std::move(shared_respond), std::forward<Input>(input));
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
    using LocalCtxTuple = impl::PipelineLocalContextOf<FullStepsTuple>;
    auto local_ctx = std::make_shared<LocalCtxTuple>();
    auto shared_respond =
        std::make_shared<std::decay_t<decltype(final_respond)>>(
            std::move(final_respond));
    impl::backward_impl<static_cast<int>(sizeof...(Steps))>(
        ctx_, steps_, std::move(local_ctx), std::move(shared_respond),
        std::forward<Input>(data));
  }

 protected:
  Context* ctx_;
  FullStepsTuple steps_;
  std::function<void(OutputType)> final_out_;
};

}  // namespace synapse

#endif  // SYNAPSE_PIPELINE_H_
