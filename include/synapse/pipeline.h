#ifndef SYNAPSE_PIPELINE_H_
#define SYNAPSE_PIPELINE_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace synapse {

inline uint64_t new_token() {
  thread_local std::random_device rd;
  thread_local std::mt19937_64 generator(rd());
  std::uniform_int_distribution<uint64_t> distribution(
      1, std::numeric_limits<uint64_t>::max());
  return distribution(generator);
}

struct RawPipeline {
  virtual ~RawPipeline() = default;
  virtual void on_data(std::vector<uint8_t> data) = 0;
};

namespace impl {

struct EmptyContext {};

// IndexOf compile-time helper
template <typename T, typename... Ts>
struct IndexOf;

template <typename T, typename... Ts>
struct IndexOf<T, T, Ts...> : std::integral_constant<size_t, 0> {};

template <typename T, typename U, typename... Ts>
struct IndexOf<T, U, Ts...>
    : std::integral_constant<size_t, 1 + IndexOf<T, Ts...>::value> {};

// Type traits for contexts
template <typename T, typename = void>
struct GetSessionContext {
  using type = EmptyContext;
};

template <typename T>
struct GetSessionContext<T, std::void_t<typename T::SessionContext>> {
  using type = typename T::SessionContext;
};

template <typename T, typename = void>
struct GetMessageContext {
  using type = EmptyContext;
};

template <typename T>
struct GetMessageContext<T, std::void_t<typename T::MessageContext>> {
  using type = typename T::MessageContext;
};

// Aggregated tuple types
template <typename Tuple>
struct GetPipelineSessionContext;

template <typename... T>
struct GetPipelineSessionContext<std::tuple<T...>> {
  using type = std::tuple<typename GetSessionContext<T>::type...>;
};

template <typename Tuple>
struct GetPipelineMessageContext;

template <typename... T>
struct GetPipelineMessageContext<std::tuple<T...>> {
  using type = std::tuple<typename GetMessageContext<T>::type...>;
};

template <typename Step, typename Pipeline, typename Input, typename Next,
          typename Respond>
void call_preprocess(Step& step, Pipeline* pipeline, uint64_t token,
                     Input&& input, Next&& next, Respond&& respond) {
  step.preprocess_request(pipeline, token, std::forward<Input>(input),
                          std::forward<Next>(next),
                          std::forward<Respond>(respond));
}

template <typename Step, typename Pipeline, typename Input, typename Next>
void call_postprocess(Step& step, Pipeline* pipeline, uint64_t token,
                      Input&& input, Next&& next) {
  step.postprocess_response(pipeline, token, std::forward<Input>(input),
                            std::forward<Next>(next));
}

template <int Index, typename Pipeline, typename Tuple, typename FinalRespond,
          typename ResInput>
void backward_impl(Pipeline* pipeline, Tuple& steps, uint64_t token,
                   std::shared_ptr<FinalRespond> final_respond,
                   ResInput&& input);

template <size_t Index = 0, typename Pipeline, typename Tuple, typename Input,
          typename Handler, typename FinalRespond>
void forward_impl(Pipeline* pipeline, Tuple& steps, uint64_t token,
                  Input&& input, Handler&& handler,
                  std::shared_ptr<FinalRespond> final_respond) {
  if constexpr (Index < std::tuple_size_v<Tuple>) {
    auto next = [pipeline, &steps, token,
                 handler = std::forward<Handler>(handler),
                 final_respond](auto&& next_input) mutable {
      forward_impl<Index + 1>(pipeline, steps, token,
                              std::forward<decltype(next_input)>(next_input),
                              std::move(handler), final_respond);
    };

    auto respond = [pipeline, &steps, token,
                    final_respond](auto&& resp_input) mutable {
      backward_impl<static_cast<int>(Index) - 1>(
          pipeline, steps, token, final_respond,
          std::forward<decltype(resp_input)>(resp_input));
    };

    call_preprocess<std::tuple_element_t<Index, Tuple>>(
        std::get<Index>(steps), pipeline, token, std::forward<Input>(input),
        std::move(next), std::move(respond));
  } else {
    // Reached terminus: call the handler!
    handler(
        token, std::forward<Input>(input),
        [pipeline, &steps, token, final_respond](auto&& resp_input) mutable {
          backward_impl<static_cast<int>(std::tuple_size_v<Tuple>) - 1>(
              pipeline, steps, token, final_respond,
              std::forward<decltype(resp_input)>(resp_input));
        });
  }
}

template <int Index, typename Pipeline, typename Tuple, typename FinalRespond,
          typename ResInput>
void backward_impl(Pipeline* pipeline, Tuple& steps, uint64_t token,
                   std::shared_ptr<FinalRespond> final_respond,
                   ResInput&& input) {
  if constexpr (Index >= 0) {
    auto next = [pipeline, &steps, token,
                 final_respond](auto&& res_output) mutable {
      backward_impl<Index - 1>(pipeline, steps, token, final_respond,
                               std::forward<decltype(res_output)>(res_output));
    };

    call_postprocess<std::tuple_element_t<Index, Tuple>>(
        std::get<Index>(steps), pipeline, token, std::forward<ResInput>(input),
        std::move(next));
  } else {
    (*final_respond)(std::forward<ResInput>(input));
  }
}

template <typename Step, typename Pipeline, typename = void>
struct has_on_pipeline_start : std::false_type {};

template <typename Step, typename Pipeline>
struct has_on_pipeline_start<
    Step, Pipeline,
    std::void_t<decltype(std::declval<Step&>().on_pipeline_start(
        std::declval<Pipeline*>(), std::declval<uint64_t>(),
        std::declval<std::function<void(int)>>()))>> : std::true_type {};

template <typename Step, typename Pipeline>
inline constexpr bool has_on_pipeline_start_v =
    has_on_pipeline_start<Step, Pipeline>::value;

template <typename Step, typename Pipeline, typename = void>
struct has_on_pipeline_stop : std::false_type {};

template <typename Step, typename Pipeline>
struct has_on_pipeline_stop<
    Step, Pipeline,
    std::void_t<decltype(std::declval<Step&>().on_pipeline_stop(
        std::declval<Pipeline*>(), std::declval<uint64_t>()))>>
    : std::true_type {};

template <typename Step, typename Pipeline>
inline constexpr bool has_on_pipeline_stop_v =
    has_on_pipeline_stop<Step, Pipeline>::value;

}  // namespace impl

template <typename Derived, typename GlobalCtx, typename OutputType,
          typename... Steps>
class PipelineHandler {
 public:
  using OutputTypeType = OutputType;
  using FullStepsTuple = std::tuple<Steps...>;
  using SessionContextTuple =
      typename impl::GetPipelineSessionContext<FullStepsTuple>::type;
  using MessageContextTuple =
      typename impl::GetPipelineMessageContext<FullStepsTuple>::type;
  using FinalOut = std::function<void(uint64_t, OutputType)>;
  using Respond = std::function<void(OutputType)>;

  explicit PipelineHandler(GlobalCtx* global_ctx, FinalOut final_out)
      : global_ctx_(global_ctx), steps_(), final_out_(std::move(final_out)) {}

  ~PipelineHandler() { stop(); }

  template <typename Input>
  void on_data(uint64_t token, Input data) {
    on_data_impl<Input>(token, std::move(data));
  }

  template <typename Input>
  void send_data(Input data) {
    send_data_at<static_cast<int>(sizeof...(Steps)) - 1>(
        std::forward<Input>(data));
  }

  template <typename Step, typename Input>
  void send_data_from(Input data) {
    constexpr int idx = static_cast<int>(impl::IndexOf<Step, Steps...>::value);
    send_data_at<idx - 1>(std::forward<Input>(data));
  }

  template <int Index, typename Input>
  void send_data_at(Input data) {
    uint64_t sender_token = new_token();
    {
      std::lock_guard<std::mutex> lock(message_contexts_mutex_);
      message_contexts_.emplace(sender_token, MessageContextTuple{});
    }

    auto final_respond = [this, sender_token](auto&& response_data) {
      auto out = final_out_;
      {
        std::lock_guard<std::mutex> lock(message_contexts_mutex_);
        message_contexts_.erase(sender_token);
      }
      if (out) {
        out(sender_token, std::forward<decltype(response_data)>(response_data));
      }
    };
    auto shared_respond =
        std::make_shared<std::decay_t<decltype(final_respond)>>(
            std::move(final_respond));

    impl::backward_impl<Index>(static_cast<Derived*>(this), steps_,
                               sender_token, std::move(shared_respond),
                               std::forward<Input>(data));
  }

  GlobalCtx* global_ctx() const { return global_ctx_; }

  void start() { start_steps<0>(); }

  void stop() { stop_steps<0>(); }

  template <typename Step>
  auto& get_session_state() {
    constexpr size_t idx = impl::IndexOf<Step, Steps...>::value;
    return std::get<idx>(session_contexts_);
  }

  template <typename Step>
  const auto& get_session_state() const {
    constexpr size_t idx = impl::IndexOf<Step, Steps...>::value;
    return std::get<idx>(session_contexts_);
  }

  template <typename Step>
  auto& get_message_state(uint64_t token) {
    std::lock_guard<std::mutex> lock(message_contexts_mutex_);
    auto it = message_contexts_.find(token);
    if (it == message_contexts_.end()) {
      static MessageContextTuple empty_tuple{};
      constexpr size_t idx = impl::IndexOf<Step, Steps...>::value;
      return std::get<idx>(empty_tuple);
    }
    constexpr size_t idx = impl::IndexOf<Step, Steps...>::value;
    return std::get<idx>(it->second);
  }

  template <typename Step>
  const auto& get_message_state(uint64_t token) const {
    std::lock_guard<std::mutex> lock(message_contexts_mutex_);
    auto it = message_contexts_.find(token);
    if (it == message_contexts_.end()) {
      static const MessageContextTuple empty_tuple{};
      return std::get<impl::IndexOf<Step, Steps...>::value>(empty_tuple);
    }
    constexpr size_t idx = impl::IndexOf<Step, Steps...>::value;
    return std::get<idx>(it->second);
  }

  // Get state by index (for tests and generic access)
  template <size_t Index>
  auto& get_session_state() {
    return std::get<Index>(session_contexts_);
  }

  template <size_t Index>
  const auto& get_session_state() const {
    return std::get<Index>(session_contexts_);
  }

  template <size_t Index>
  auto& get_message_state(uint64_t token) {
    std::lock_guard<std::mutex> lock(message_contexts_mutex_);
    auto it = message_contexts_.find(token);
    if (it == message_contexts_.end()) {
      static MessageContextTuple empty_tuple{};
      return std::get<Index>(empty_tuple);
    }
    return std::get<Index>(it->second);
  }

  template <size_t Index>
  const auto& get_message_state(uint64_t token) const {
    std::lock_guard<std::mutex> lock(message_contexts_mutex_);
    auto it = message_contexts_.find(token);
    if (it == message_contexts_.end()) {
      static const MessageContextTuple empty_tuple{};
      return std::get<Index>(empty_tuple);
    }
    return std::get<Index>(it->second);
  }

 private:
  template <size_t I>
  void start_steps() {
    if constexpr (I < sizeof...(Steps)) {
      using Step = std::tuple_element_t<I, FullStepsTuple>;
      if constexpr (impl::has_on_pipeline_start_v<Step, Derived>) {
        auto final_respond = [this](auto&& response_data) {
          if (final_out_) {
            final_out_(0, std::forward<decltype(response_data)>(response_data));
          }
        };
        auto shared_respond =
            std::make_shared<std::decay_t<decltype(final_respond)>>(
                std::move(final_respond));

        auto respond = [this, shared_respond](auto&& resp_input) mutable {
          impl::backward_impl<static_cast<int>(I) - 1>(
              static_cast<Derived*>(this), steps_, /*token=*/0, shared_respond,
              std::forward<decltype(resp_input)>(resp_input));
        };

        std::get<I>(steps_).on_pipeline_start(static_cast<Derived*>(this),
                                              /*token=*/0, std::move(respond));
      }
      start_steps<I + 1>();
    }
  }

  template <size_t I>
  void stop_steps() {
    if constexpr (I < sizeof...(Steps)) {
      using Step = std::tuple_element_t<I, FullStepsTuple>;
      if constexpr (impl::has_on_pipeline_stop_v<Step, Derived>) {
        std::get<I>(steps_).on_pipeline_stop(static_cast<Derived*>(this),
                                             /*token=*/0);
      }
      stop_steps<I + 1>();
    }
  }

  template <typename Input>
  void on_data_impl(uint64_t token, Input data) {
    uint64_t actual_token = token ? token : new_token();
    {
      std::lock_guard<std::mutex> lock(message_contexts_mutex_);
      message_contexts_.emplace(actual_token, MessageContextTuple{});
    }

    auto final_respond = [this, actual_token](auto&& response_data) {
      auto out = final_out_;
      {
        std::lock_guard<std::mutex> lock(message_contexts_mutex_);
        message_contexts_.erase(actual_token);
      }
      if (out) {
        out(actual_token, std::forward<decltype(response_data)>(response_data));
      }
    };

    auto handle_cb = [this](uint64_t t, auto&& handle_data, auto&& respond_cb) {
      static_cast<Derived*>(this)->handle(
          t, std::forward<decltype(handle_data)>(handle_data),
          std::forward<decltype(respond_cb)>(respond_cb));
    };

    auto shared_respond =
        std::make_shared<std::decay_t<decltype(final_respond)>>(
            std::move(final_respond));

    impl::forward_impl<0>(static_cast<Derived*>(this), steps_, actual_token,
                          std::forward<Input>(data), std::move(handle_cb),
                          std::move(shared_respond));
  }

 protected:
  GlobalCtx* global_ctx_;
  FullStepsTuple steps_;
  FinalOut final_out_;
  SessionContextTuple session_contexts_;
  mutable std::mutex message_contexts_mutex_;
  std::unordered_map<uint64_t, MessageContextTuple> message_contexts_;
};

}  // namespace synapse

#endif  // SYNAPSE_PIPELINE_H_
