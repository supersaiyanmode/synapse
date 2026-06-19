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
    auto pipeline = std::make_shared<Handler>(
        ctx, [pipeline, respond = std::move(respond)](HTTPResponse res) {
          respond(std::move(res));
        });
    static std::atomic<uint64_t> counter{1};
    uint64_t token = counter.fetch_add(1, std::memory_order_relaxed);
    pipeline->on_data(token, std::move(req));
  };
}

}  // namespace synapse

#endif  // SYNAPSE_HTTP_PIPELINE_H_
