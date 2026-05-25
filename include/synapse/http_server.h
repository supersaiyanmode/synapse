#ifndef SYNAPSE_HTTP_SERVER_H_
#define SYNAPSE_HTTP_SERVER_H_

#include <synapse/http.h>
#include <synapse/scheduler.h>
#include <synapse/websocket.h>

#include <functional>
#include <memory>
#include <string>

namespace synapse {

struct HTTPServer {
  virtual ~HTTPServer() = default;

  virtual void register_handler(
      const std::string& url,
      std::function<HTTPResponse(const HTTPRequest&)> callback) = 0;

  virtual void register_fallback_handler(
      std::function<HTTPResponse(const HTTPRequest&)> callback) = 0;

  virtual void register_handler(
      const std::string& url,
      std::unique_ptr<RawWebSocketController> controller) = 0;
};

std::unique_ptr<HTTPServer> create_http_server(Scheduler* scheduler, int port);

}  // namespace synapse

#endif  // SYNAPSE_HTTP_SERVER_H_
