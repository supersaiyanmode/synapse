#ifndef SYNAPSE_MUX_H_
#define SYNAPSE_MUX_H_

#include <synapse/pipeline.h>

#include <functional>
#include <memory>
#include <mutex>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace synapse {

namespace impl {

template <typename... R>
struct GetMuxKeyType {
  using type = int;
};

template <typename First, typename... Rest>
struct GetMuxKeyType<First, Rest...> {
  using type = std::decay_t<decltype(First::key)>;
};

}  // namespace impl

// Route represents a mapping between a compile-time key and a sub-pipeline
template <auto Key, typename Pipeline>
struct Route {
  static constexpr auto key = Key;
  using HandlerType = Pipeline;
};

template <typename Extractor, typename Reattacher, typename ErrorGenerator,
          typename... Routes>
class Router {
  static_assert(sizeof...(Routes) > 0,
                "Router must be initialized with at least one Route");

 private:
  using KeyType = typename impl::GetMuxKeyType<Routes...>::type;
  using FirstRoute = std::tuple_element_t<0, std::tuple<Routes...>>;
  using ChildOutputType = typename FirstRoute::HandlerType::OutputTypeType;
  using OuterOutputType = std::decay_t<decltype(Reattacher::reattach(
      std::declval<KeyType>(), std::declval<ChildOutputType>()))>;
  using NextCallback = std::function<void(OuterOutputType)>;

 public:
  struct MessageContext {
    KeyType key{};
  };

  Router() = default;

  template <typename Pipeline, typename Next, typename Respond, typename Input>
  void preprocess_request(Pipeline* pipeline, uint64_t token, Input&& data,
                          Next&& next, Respond&& respond) {
    auto [key, clean_payload] = Extractor::extract(std::forward<Input>(data));

    auto& local = pipeline->template get_message_state<Router>(token);
    local.key = key;

    {
      std::lock_guard<std::mutex> lock(next_callbacks_mutex_);
      next_callbacks_[token] =
          [next = std::forward<Next>(next)](OuterOutputType out_data) mutable {
            next(std::move(out_data));
          };
    }

    bool success = route_request<0>(pipeline, token, std::move(clean_payload));
    if (!success) {
      {
        std::lock_guard<std::mutex> lock(next_callbacks_mutex_);
        next_callbacks_.erase(token);
      }
      auto err_resp = ErrorGenerator::generate(key);
      respond(std::move(err_resp));
    }
  }

  template <typename Pipeline, typename Next, typename Input>
  void postprocess_response(Pipeline* pipeline, uint64_t token, Input&& data,
                            Next&& next) {
    next(std::forward<Input>(data));
  }

  template <typename Pipeline, typename Respond>
  void on_pipeline_start(Pipeline* pipeline, uint64_t token,
                         Respond&& respond) {
    initialize_handlers<0>(pipeline);
    start_child_pipelines<0>();
  }

  template <typename Pipeline>
  void on_pipeline_stop(Pipeline* pipeline, uint64_t token) {
    stop_child_pipelines<0>();
  }

 private:
  template <size_t I, typename Pipeline>
  void initialize_handlers(Pipeline* pipeline) {
    if constexpr (I < sizeof...(Routes)) {
      using CurrentRoute = std::tuple_element_t<I, std::tuple<Routes...>>;
      using ChildPipeline = typename CurrentRoute::HandlerType;

      auto child_out = [this, pipeline, key = CurrentRoute::key](
                           uint64_t token,
                           typename ChildPipeline::OutputTypeType data) {
        auto reattached = Reattacher::reattach(key, std::move(data));
        NextCallback next_cb;
        bool found = false;
        {
          std::lock_guard<std::mutex> lock(next_callbacks_mutex_);
          auto it = next_callbacks_.find(token);
          if (it != next_callbacks_.end()) {
            next_cb = std::move(it->second);
            next_callbacks_.erase(it);
            found = true;
          }
        }
        if (found) {
          if (next_cb) {
            next_cb(std::move(reattached));
          }
        } else {
          using MyType =
              Router<Extractor, Reattacher, ErrorGenerator, Routes...>;
          pipeline->template send_data_from<MyType>(std::move(reattached));
        }
      };

      std::get<I>(handlers_) = std::make_unique<ChildPipeline>(
          pipeline->global_ctx(), std::move(child_out));
      initialize_handlers<I + 1>(pipeline);
    }
  }

  template <size_t I>
  void start_child_pipelines() {
    if constexpr (I < sizeof...(Routes)) {
      std::get<I>(handlers_)->start();
      start_child_pipelines<I + 1>();
    }
  }

  template <size_t I>
  void stop_child_pipelines() {
    if constexpr (I < sizeof...(Routes)) {
      std::get<I>(handlers_)->stop();
      stop_child_pipelines<I + 1>();
    }
  }

  template <size_t I, typename Pipeline, typename Payload>
  bool route_request(Pipeline* pipeline, uint64_t token, Payload&& payload) {
    if constexpr (I < sizeof...(Routes)) {
      using CurrentRoute = std::tuple_element_t<I, std::tuple<Routes...>>;
      auto& local = pipeline->template get_message_state<Router>(token);
      if (local.key == CurrentRoute::key) {
        auto& child_pipeline = std::get<I>(handlers_);
        child_pipeline->on_data(token, std::forward<Payload>(payload));
        return true;
      } else {
        return route_request<I + 1>(pipeline, token,
                                    std::forward<Payload>(payload));
      }
    } else {
      return false;
    }
  }

  std::tuple<std::unique_ptr<typename Routes::HandlerType>...> handlers_;
  std::unordered_map<uint64_t, NextCallback> next_callbacks_;
  std::mutex next_callbacks_mutex_;
};

}  // namespace synapse

#endif  // SYNAPSE_MUX_H_
