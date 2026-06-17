#ifndef SYNAPSE_MUX_H_
#define SYNAPSE_MUX_H_

#include <synapse/pipeline.h>

#include <functional>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace synapse {
namespace impl {

// SubInnermostMiddleware is the terminal step for a sub-pipeline.
// It routes the final request to the sub-handler's handle method.
template <typename Handler>
struct SubInnermostMiddleware {
  template <typename Context, typename Input, typename Next, typename Respond>
  void preprocess_request(Context* ctx, Input&& data, Next, Respond respond) {
    handler->handle(ctx, std::forward<Input>(data), std::move(respond));
  }

  template <typename Context, typename Input, typename Next>
  void postprocess_response(Context* ctx, Input&& data, Next next) {
    next(std::forward<Input>(data));
  }

  Handler* handler;
};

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
template <auto Key, typename Handler, typename... Steps>
struct Route {
  static constexpr auto key = Key;
  using HandlerType = Handler;
  using StepsTuple =
      std::tuple<Steps..., impl::SubInnermostMiddleware<Handler>>;
};

// Router is the multiplexing middleware that branches into sub-pipelines
template <typename Extractor, typename Reattacher, typename ErrorGenerator,
          typename... Routes>
class Router {
  static_assert(sizeof...(Routes) > 0,
                "Router must be initialized with at least one Route");

 private:
  using KeyType = typename impl::GetMuxKeyType<Routes...>::type;

 public:
  struct LocalContext {
    KeyType key{};
  };

  Router() {
    initialize_handlers(std::make_index_sequence<sizeof...(Routes)>{});
  }

  template <typename Context, typename LocalCtx, typename Input, typename Next,
            typename Respond>
  void preprocess_request(Context* ctx, LocalCtx& local, Input&& data,
                          Next&& next, Respond&& respond) {
    auto [key, clean_payload] = Extractor::extract(std::forward<Input>(data));
    local.key = key;

    bool success = route_request<0>(ctx, local, std::move(clean_payload),
                                    std::forward<Respond>(respond));
    if (!success) {
      auto err_resp = ErrorGenerator::generate(key);
      respond(std::move(err_resp));
    }
  }

  template <typename Context, typename LocalCtx, typename Input, typename Next>
  void postprocess_response(Context* ctx, LocalCtx& local, Input&& data,
                            Next&& next) {
    next(std::forward<Input>(data));
  }

  // Exposed sub-pipelines and handler instances
  std::tuple<typename Routes::StepsTuple...> sub_pipelines_;
  std::tuple<typename Routes::HandlerType...> handlers_;

 private:
  template <size_t... Is>
  void initialize_handlers(std::index_sequence<Is...>) {
    (initialize_handler_at<Is>(), ...);
  }

  template <size_t I>
  void initialize_handler_at() {
    using RouteType = std::tuple_element_t<I, std::tuple<Routes...>>;
    using StepsTupleType = typename RouteType::StepsTuple;
    constexpr size_t innermost_idx = std::tuple_size_v<StepsTupleType> - 1;

    std::get<innermost_idx>(std::get<I>(sub_pipelines_)).handler =
        &std::get<I>(handlers_);
  }

  template <size_t I, typename Context, typename LocalCtx, typename Payload,
            typename Respond>
  bool route_request(Context* ctx, LocalCtx& local, Payload&& payload,
                     Respond&& respond) {
    if constexpr (I < sizeof...(Routes)) {
      using CurrentRoute = std::tuple_element_t<I, std::tuple<Routes...>>;
      if (local.key == CurrentRoute::key) {
        auto sub_respond = [routing_key = local.key,
                            respond = std::forward<Respond>(respond)](
                               auto&& sub_response) mutable {
          auto final_response = Reattacher::reattach(
              routing_key, std::forward<decltype(sub_response)>(sub_response));
          respond(std::move(final_response));
        };

        impl::forward<0>(ctx, std::get<I>(sub_pipelines_),
                         std::forward<Payload>(payload),
                         std::move(sub_respond));
        return true;
      } else {
        return route_request<I + 1>(ctx, local, std::forward<Payload>(payload),
                                    std::forward<Respond>(respond));
      }
    } else {
      return false;
    }
  }
};

}  // namespace synapse

#endif  // SYNAPSE_MUX_H_
