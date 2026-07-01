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

template <typename PipelineType>
class WebSocketPipelineWrapper : public WebSocketConnectionHandler {
 public:
  WebSocketPipelineWrapper(WebSocketConnection conn,
                           std::unique_ptr<PipelineType> pipeline)
      : WebSocketConnectionHandler(std::move(conn)),
        pipeline_(std::move(pipeline)) {}

  void on_data(std::vector<uint8_t> data) override {
    pipeline_->on_data(std::move(data));
  }

 private:
  std::unique_ptr<PipelineType> pipeline_;
};

template <typename Factory>
auto make_per_connection_websocket_pipeline(Factory factory) {
  using PipelineType = typename std::invoke_result_t<
      Factory, std::function<void(std::vector<uint8_t>)>>::element_type;

  return std::make_unique<WebSocketController>(
      [factory = std::move(factory)](WebSocketConnection conn) {
        return std::make_unique<WebSocketPipelineWrapper<PipelineType>>(
            conn, factory([conn](std::vector<uint8_t> data) {
              conn.send(std::move(data));
            }));
      });
}

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
