#include <synapse/websocket.h>

namespace synapse {
namespace impl {

class WebSocketClient {
 public:
  virtual ~WebSocketClient() = default;
  virtual void send(std::vector<uint8_t> data) = 0;
};

}  // namespace impl

WebSocketConnection::WebSocketConnection(
    std::weak_ptr<impl::WebSocketClient> impl)
    : impl_(std::move(impl)) {}

void WebSocketConnection::send(std::vector<uint8_t> data) const {
  if (auto s = impl_.lock()) {
    s->send(std::move(data));
  }
}

}  // namespace synapse
