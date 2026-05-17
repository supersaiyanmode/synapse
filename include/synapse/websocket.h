#ifndef SYNAPSE_WEBSOCKET_H_
#define SYNAPSE_WEBSOCKET_H_

#include <synapse/scheduler.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace synapse {

namespace impl {
class WebSocketClient;
}

class WebSocketConnection {
 public:
  WebSocketConnection() = default;
  explicit WebSocketConnection(std::weak_ptr<impl::WebSocketClient> impl);

  void send(std::vector<uint8_t> data) const;

  explicit operator bool() const { return !impl_.expired(); }

 private:
  std::weak_ptr<impl::WebSocketClient> impl_;
};

struct WebSocketController {
  virtual ~WebSocketController() = default;

  virtual void on_connect(WebSocketConnection conn) = 0;
  virtual void on_disconnect(WebSocketConnection conn) = 0;
  virtual void on_data(WebSocketConnection conn, std::vector<uint8_t> data) = 0;
};

WebSocketConnection open_websocket(
    Scheduler* scheduler, const std::string& url,
    std::shared_ptr<WebSocketController> controller);

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_H_
