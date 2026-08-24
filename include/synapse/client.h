#ifndef SYNAPSE_CLIENT_H_
#define SYNAPSE_CLIENT_H_

#include <synapse/http_client.h>
#include <synapse/scheduler.h>
#include <synapse/websocket.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>

namespace synapse {

enum class TimeoutBehavior {
  kIgnore,
  kException,
  kClose,
};

struct Client {
  virtual ~Client() = default;

  virtual HTTPClient* open_http(
      HTTPRequest request, std::function<void(const HTTPResponse&)> callback,
      std::chrono::milliseconds timeout = std::chrono::milliseconds(0),
      TimeoutBehavior timeout_behavior = TimeoutBehavior::kClose) = 0;

  virtual WebSocketClient* open_websocket(
      const std::string& url, WebSocketConnectionFactory factory,
      std::chrono::milliseconds timeout = std::chrono::milliseconds(0),
      TimeoutBehavior timeout_behavior = TimeoutBehavior::kClose) = 0;
};

std::unique_ptr<Client> create_client(Scheduler* scheduler);

}  // namespace synapse

#endif  // SYNAPSE_CLIENT_H_
