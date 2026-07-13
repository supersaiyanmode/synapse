#ifndef SYNAPSE_HTTP_PIPELINE_H_
#define SYNAPSE_HTTP_PIPELINE_H_

#include <synapse/http_server.h>
#include <synapse/pipeline.h>

#include <atomic>
#include <memory>
#include <tuple>
#include <utility>

namespace synapse {

template <typename Handler, typename Context>
HTTPAsyncHandler make_http_pipeline(Context* ctx) {
  return [ctx](HTTPRequest req, HTTPResponder respond) {
    static std::atomic<uint64_t> counter{1};
    uint64_t token = counter.fetch_add(1, std::memory_order_relaxed);
    auto p_handler = new Handler*(nullptr);
    *p_handler = new Handler(
        ctx, [p_handler, respond = std::move(respond)](uint64_t, HTTPResponse res) {
          respond(std::move(res));
          auto h = *p_handler;
          delete p_handler;
          delete h;
        });
    (*p_handler)->start();
    (*p_handler)->on_data(token, std::move(req));
  };
}

}  // namespace synapse

#endif  // SYNAPSE_HTTP_PIPELINE_H_
