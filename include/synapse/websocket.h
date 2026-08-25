#ifndef SYNAPSE_WEBSOCKET_H_
#define SYNAPSE_WEBSOCKET_H_

#include <synapse/common.h>
#include <synapse/scheduler.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace synapse {

class WebSocketClient : public Connection {
 public:
  virtual ~WebSocketClient() = default;
  virtual void send(std::vector<uint8_t> data) = 0;
};

class WebSocketConnection {
 public:
  WebSocketConnection() = default;
  explicit WebSocketConnection(std::weak_ptr<WebSocketClient> impl);

  void send(std::vector<uint8_t> data) const;

  explicit operator bool() const { return !impl_.expired(); }

  bool operator<(const WebSocketConnection& other) const {
    return impl_.owner_before(other.impl_);
  }

 private:
  std::weak_ptr<WebSocketClient> impl_;
};

struct RawWebSocketController {
  virtual ~RawWebSocketController() = default;

  virtual void on_connect(WebSocketConnection conn) = 0;
  virtual void on_disconnect(WebSocketConnection conn) = 0;
  virtual void on_data(WebSocketConnection conn, std::vector<uint8_t> data) = 0;
};

/**
 * @brief Handles a single connection. Typically used by WebSocket client.
 */
struct WebSocketConnectionHandler {
  explicit WebSocketConnectionHandler(WebSocketConnection conn)
      : conn_(std::move(conn)) {}
  virtual ~WebSocketConnectionHandler() = default;

  virtual void on_data(std::vector<uint8_t> data) = 0;

  void send(std::vector<uint8_t> data) { conn_.send(std::move(data)); }

 protected:
  WebSocketConnection conn_;
};

using WebSocketConnectionFactory =
    std::function<std::unique_ptr<WebSocketConnectionHandler>(
        WebSocketConnection)>;

/**
 * @brief Invokes the factory for each connection, and lets the resulting
 *        WebSocketConnectionHandler handle said connection. Typically used by
 *        server that handles multiple connections.
 */
struct WebSocketController : public RawWebSocketController {
  explicit WebSocketController(WebSocketConnectionFactory factory);
  ~WebSocketController() override = default;

 private:
  void on_connect(WebSocketConnection conn) override;
  void on_disconnect(WebSocketConnection conn) override;
  void on_data(WebSocketConnection conn, std::vector<uint8_t> data) override;

  WebSocketConnectionFactory factory_;
  std::map<WebSocketConnection, std::unique_ptr<WebSocketConnectionHandler>>
      handlers_;
};

std::shared_ptr<WebSocketClient> open_websocket(
    Scheduler* scheduler, const std::string& url,
    WebSocketConnectionFactory factory);

namespace impl {

std::unique_ptr<Connection> make_websocket_client(
    void** context_ptr, ConnectionManager& connection_manager,
    const std::string& url, WebSocketConnectionFactory factory);

int handle_lws_ws_callback(Connection* conn, void* wsi, int reason, void* user,
                           void* in, unsigned long len);

}  // namespace impl

}  // namespace synapse

#endif  // SYNAPSE_WEBSOCKET_H_
