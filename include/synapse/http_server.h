#ifndef SYNAPSE_HTTP_SERVER_H_
#define SYNAPSE_HTTP_SERVER_H_

#include <synapse/http.h>
#include <synapse/scheduler.h>
#include <synapse/websocket.h>

#include <functional>
#include <memory>
#include <string>
#include <variant>

namespace synapse {

using HTTPResponder = std::function<void(HTTPResponse)>;

struct HTTPController {
  virtual ~HTTPController() = default;

  virtual void on_request(HTTPRequest, HTTPResponder) = 0;
};

using HTTPAsyncHandler = std::function<void(HTTPRequest, HTTPResponder)>;
using HTTPSyncHandler = std::function<HTTPResponse(const HTTPRequest&)>;
using HTTPHandler = std::variant<HTTPSyncHandler, HTTPAsyncHandler,
                                 std::unique_ptr<HTTPController>>;

struct HTTPServer {
  virtual ~HTTPServer() = default;

  virtual void register_handler(const std::string& url,
                                HTTPHandler handler) = 0;

  virtual void register_fallback_handler(HTTPHandler handler) = 0;

  virtual void register_handler(
      const std::string& url,
      std::unique_ptr<RawWebSocketController> controller) = 0;
};

std::unique_ptr<HTTPServer> create_http_server(Scheduler* scheduler, int port);

}  // namespace synapse

#endif  // SYNAPSE_HTTP_SERVER_H_
