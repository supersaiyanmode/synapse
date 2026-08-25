#ifndef SYNAPSE_HTTP_CLIENT_H_
#define SYNAPSE_HTTP_CLIENT_H_

#include <synapse/common.h>
#include <synapse/http.h>
#include <synapse/scheduler.h>

#include <functional>
#include <memory>

namespace synapse {

enum class HTTPRequestStatus {
  kConnectionError,
  kRequestSent,
  kResponseReceived,
};

struct HTTPClient : public Connection {
  virtual ~HTTPClient() = default;

  virtual HTTPRequestStatus status() = 0;
};

namespace impl {

std::unique_ptr<Connection> make_http_client(
    void** context_ptr, ConnectionManager& connection_manager,
    HTTPRequest request, std::function<void(const HTTPResponse&)> callback);

int handle_lws_http_callback(Connection* conn, void* wsi, int reason,
                             void* user, void* in, unsigned long len);

}  // namespace impl

void open_http(Scheduler* scheduler, HTTPRequest request,
               std::function<void(const HTTPResponse&)> callback);

}  // namespace synapse

#endif  // SYNAPSE_HTTP_CLIENT_H_
