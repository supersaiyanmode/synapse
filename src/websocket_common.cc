#include <synapse/websocket.h>

namespace synapse {

WebSocketConnection::WebSocketConnection(
    std::weak_ptr<impl::WebSocketClient> impl)
    : impl_(std::move(impl)) {}

void WebSocketConnection::send(std::vector<uint8_t> data) const {
  if (auto s = impl_.lock()) {
    s->send(std::move(data));
  }
}

WebSocketController::WebSocketController(WebSocketConnectionFactory factory)
    : factory_(std::move(factory)) {}

void WebSocketController::on_connect(WebSocketConnection conn) {
  handlers_[conn] = factory_(conn);
}

void WebSocketController::on_disconnect(WebSocketConnection conn) {
  handlers_.erase(conn);
}

void WebSocketController::on_data(WebSocketConnection conn,
                                  std::vector<uint8_t> data) {
  auto it = handlers_.find(conn);
  if (it != handlers_.end()) {
    it->second->on_data(std::move(data));
  }
}

}  // namespace synapse
