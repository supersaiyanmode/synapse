#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/pipeline.h>
#include <synapse/websocket.h>

#include <atomic>
#include <functional>
#include <memory>
#include <type_traits>
#include <vector>

namespace synapse {
namespace impl {

template <typename T>
struct unwrap_unique_ptr {};

}  // namespace impl

template <typename Factory>
class WebSocketPipelineWrapper : public WebSocketConnectionHandler {
  using PipelineType = typename std::invoke_result_t<
      Factory,
      std::function<void(uint64_t, std::vector<uint8_t>)>>::element_type;

 public:
  WebSocketPipelineWrapper(WebSocketConnection conn, Factory factory)
      : WebSocketConnectionHandler(std::move(conn)),
        pipeline_(factory([this](uint64_t, std::vector<uint8_t> data) {
          send(std::move(data));
        })) {
    pipeline_->start();
  }

  void on_data(std::vector<uint8_t> data) override {
    pipeline_->on_data(0, std::move(data));
  }

 private:
  std::unique_ptr<PipelineType> pipeline_;
};

template <typename Factory>
auto make_per_connection_websocket_server_pipeline(Factory factory) {
  return std::make_unique<WebSocketController>([factory](
                                                   WebSocketConnection conn) {
    return std::make_unique<WebSocketPipelineWrapper<Factory>>(conn, factory);
  });
}

template <typename Factory>
auto make_websocket_client_pipeline(Factory factory) {
  return [factory](WebSocketConnection conn) {
    return std::make_unique<WebSocketPipelineWrapper<Factory>>(conn, factory);
  };
}

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
