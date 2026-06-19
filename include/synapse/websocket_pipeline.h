#ifndef SYNAPSE_WEBSOCKET_PIPELINE_H_
#define SYNAPSE_WEBSOCKET_PIPELINE_H_

#include <synapse/pipeline.h>
#include <synapse/websocket.h>

#include <atomic>
#include <functional>
#include <memory>
#include <vector>

namespace synapse {

template <typename PipelineType>
class WebSocketPipelineWrapper : public WebSocketConnectionHandler {
 public:
  WebSocketPipelineWrapper(WebSocketConnection conn,
                           std::unique_ptr<PipelineType> pipeline)
      : WebSocketConnectionHandler(conn),
        conn_(std::move(conn)),
        pipeline_(std::move(pipeline)) {}

  void on_data(std::vector<uint8_t> data) override {
    static std::atomic<uint64_t> counter{1};
    uint64_t token = counter.fetch_add(1, std::memory_order_relaxed);
    pipeline_->on_data(token, std::move(data));
  }

  WebSocketConnection conn_;

 private:
  std::unique_ptr<PipelineType> pipeline_;
};

template <typename PipelineType, typename Factory>
auto wrap_websocket_pipeline(Factory factory) {
  return [factory = std::move(factory)](WebSocketConnection conn) {
    auto callback = [conn](std::vector<uint8_t> data) {
      conn.send(std::move(data));
    };
    return std::make_unique<WebSocketPipelineWrapper<PipelineType>>(
        conn, factory(std::move(callback)));
  };
}

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_PIPELINE_H_
