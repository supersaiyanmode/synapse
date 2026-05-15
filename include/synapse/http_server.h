#ifndef SYNAPSE_HTTP_SERVER_H_
#define SYNAPSE_HTTP_SERVER_H_

#include <functional>
#include <memory>
#include <string>

#include <synapse/http.h>
#include <synapse/scheduler.h>

namespace synapse {

namespace impl {
struct HTTPServerData;
}  // namespace impl

struct HTTPServer {
  HTTPServer(Scheduler* scheduler, int port);
  virtual ~HTTPServer();

  void register_handler(
      const std::string& url,
      std::function<HTTPResponse(const HTTPRequest&)> callback);

  void register_fallback_handler(
      std::function<HTTPResponse(const HTTPRequest&)> callback);

 private:
  std::shared_ptr<impl::HTTPServerData> data_;
};

}  // namespace synapse

#endif  // SYNAPSE_HTTP_SERVER_H_
