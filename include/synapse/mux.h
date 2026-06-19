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
  using StepsTuple = std::tuple<Steps...>;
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

    bool success = route_request<0>(pipeline, token, std::move(clean_payload),
                                    std::forward<Respond>(respond));
    if (!success) {
      auto err_resp = ErrorGenerator::generate(key);
      respond(std::move(err_resp));
    }
  }

  template <typename Pipeline, typename Next, typename Input>
  void postprocess_response(Pipeline* pipeline, uint64_t token, Input&& data,
                            Next&& next) {
    next(std::forward<Input>(data));
  }

  // Exposed sub-pipelines and handler instances
  std::tuple<typename Routes::StepsTuple...> sub_pipelines_;
  std::tuple<typename Routes::HandlerType...> handlers_;

 private:
  template <size_t I, typename Pipeline, typename Payload, typename Respond>
  bool route_request(Pipeline* pipeline, uint64_t token, Payload&& payload,
                     Respond&& respond) {
    if constexpr (I < sizeof...(Routes)) {
      using CurrentRoute = std::tuple_element_t<I, std::tuple<Routes...>>;
      auto& local = pipeline->template get_message_state<Router>(token);
      if (local.key == CurrentRoute::key) {
        auto sub_respond = [routing_key = local.key,
                            respond = std::forward<Respond>(respond)](
                               auto&& sub_response) mutable {
          auto final_response = Reattacher::reattach(
              routing_key, std::forward<decltype(sub_response)>(sub_response));
          respond(std::move(final_response));
        };

        auto handle_cb = [route_handler = &std::get<I>(handlers_), pipeline](
                             uint64_t t, auto&& data, auto&& respond_cb) {
          route_handler->handle(pipeline->global_ctx(),
                                std::forward<decltype(data)>(data),
                                std::move(respond_cb));
        };

        auto shared_respond =
            std::make_shared<std::decay_t<decltype(sub_respond)>>(
                std::move(sub_respond));

        impl::forward_impl<0>(pipeline, std::get<I>(sub_pipelines_), token,
                              std::forward<Payload>(payload),
                              std::move(handle_cb), std::move(shared_respond));
        return true;
      } else {
        return route_request<I + 1>(pipeline, token,
                                    std::forward<Payload>(payload),
                                    std::forward<Respond>(respond));
      }
    } else {
      return false;
    }
  }
};

}  // namespace synapse

#endif  // SYNAPSE_MUX_H_
