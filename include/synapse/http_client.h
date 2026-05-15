#ifndef SYNAPSE_HTTP_CLIENT_H_
#define SYNAPSE_HTTP_CLIENT_H_

#include <synapse/http.h>
#include <synapse/scheduler.h>

#include <functional>

namespace synapse {

void open_http(Scheduler* scheduler, HTTPRequest request,
               std::function<void(const HTTPResponse&)> callback);

}  // namespace synapse

#endif  // SYNAPSE_HTTP_CLIENT_H_
