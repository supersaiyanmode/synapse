#include <synapse/http_client.h>
#include <synapse/http_server.h>
#include <synapse/mux.h>
#include <synapse/pipeline.h>
#include <synapse/threaded_scheduler.h>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>

namespace {

struct HTTPContext {
  std::string label;
};

// Route Keys
enum class RouteID { GET_HELLO, GET_STATUS };

// Handlers
class HelloPipeline : public synapse::PipelineHandler<HelloPipeline, HTTPContext, synapse::HTTPResponse> {
 public:
  HelloPipeline(HTTPContext* ctx, std::function<void(uint64_t, synapse::HTTPResponse)> out)
      : synapse::PipelineHandler<HelloPipeline, HTTPContext, synapse::HTTPResponse>(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t, synapse::HTTPRequest req, Respond respond) {
    synapse::HTTPResponse response;
    response.status_code = 200;
    response.headers["Content-Type"] = "text/plain";
    response.body = std::string("Hello World from HTTP Mux Router!");
    respond(std::move(response));
  }
};

class StatusPipeline : public synapse::PipelineHandler<StatusPipeline, HTTPContext, synapse::HTTPResponse> {
 public:
  StatusPipeline(HTTPContext* ctx, std::function<void(uint64_t, synapse::HTTPResponse)> out)
      : synapse::PipelineHandler<StatusPipeline, HTTPContext, synapse::HTTPResponse>(ctx, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t, synapse::HTTPRequest req, Respond respond) {
    synapse::HTTPResponse response;
    response.status_code = 200;
    response.headers["Content-Type"] = "application/json";
    response.body = std::string("{\"status\":\"OK\",\"uptime\":\"healthy\"}");
    respond(std::move(response));
  }
};

// Router Policies
struct ExampleExtractor {
  static std::pair<RouteID, synapse::HTTPRequest> extract(
      synapse::HTTPRequest req) {
    if (req.request_uri == "/hello") {
      return {RouteID::GET_HELLO, std::move(req)};
    } else if (req.request_uri == "/status") {
      return {RouteID::GET_STATUS, std::move(req)};
    }
    return {static_cast<RouteID>(-1), std::move(req)};
  }
};

struct ExampleReattacher {
  static synapse::HTTPResponse reattach(RouteID route_id,
                                        synapse::HTTPResponse res) {
    res.headers["X-Multiplex-Route"] =
        (route_id == RouteID::GET_HELLO) ? "Hello" : "Status";
    return res;
  }
};

struct ExampleErrorGenerator {
  static synapse::HTTPResponse generate(RouteID) {
    synapse::HTTPResponse response;
    response.status_code = 404;
    response.headers["Content-Type"] = "text/plain";
    response.body = std::string("Route not found in Multiplexer");
    return response;
  }
};

// Real-world Stateful Profiling Middleware
struct RequestProfiler {
  struct SessionContext {
    int total_requests = 0;
  };

  struct MessageContext {
    std::chrono::steady_clock::time_point start_time;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          synapse::HTTPRequest req, Next next,
                          Respond respond) {
    auto& session = pipeline->template get_session_state<RequestProfiler>();
    session.total_requests++;

    auto& msg = pipeline->template get_message_state<RequestProfiler>(token);
    msg.start_time = std::chrono::steady_clock::now();

    std::cout << "[Server Log] [Req #" << session.total_requests
              << "] Processing " << req.request_uri << std::endl;
    next(std::move(req));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            synapse::HTTPResponse res, Next next) {
    auto& msg = pipeline->template get_message_state<RequestProfiler>(token);
    auto duration = std::chrono::steady_clock::now() - msg.start_time;
    auto ms = std::chrono::duration_cast<std::chrono::microseconds>(duration)
                  .count() /
              1000.0;

    res.headers["X-Response-Time"] = std::to_string(ms) + "ms";
    std::cout << "[Server Log] Completed in " << ms << "ms" << std::endl;
    next(std::move(res));
  }
};

// Pipeline definition
class HTTPMuxPipeline
    : public synapse::PipelineHandler<
          HTTPMuxPipeline, HTTPContext, synapse::HTTPResponse, RequestProfiler,
          synapse::Router<
              ExampleExtractor, ExampleReattacher, ExampleErrorGenerator,
              synapse::Route<RouteID::GET_HELLO, HelloPipeline>,
              synapse::Route<RouteID::GET_STATUS, StatusPipeline>>> {
 public:
  HTTPMuxPipeline(HTTPContext* ctx,
                  std::function<void(uint64_t, synapse::HTTPResponse)> final_out)
      : synapse::PipelineHandler<
            HTTPMuxPipeline, HTTPContext, synapse::HTTPResponse,
            RequestProfiler,
            synapse::Router<
                ExampleExtractor, ExampleReattacher, ExampleErrorGenerator,
                synapse::Route<RouteID::GET_HELLO, HelloPipeline>,
                synapse::Route<RouteID::GET_STATUS, StatusPipeline>>>(
            ctx, std::move(final_out)) {}

  template <typename Respond>
  void handle(uint64_t token, synapse::HTTPResponse res, Respond respond) {
    int count = this->get_session_state<RequestProfiler>().total_requests;
    res.headers["X-Request-Index"] = std::to_string(count);
    respond(std::move(res));
  }
};

}  // namespace

int main() {
  synapse::ThreadedScheduler scheduler;
  const int port = 40789;

  // 1. Setup Server
  auto server = synapse::create_http_server(&scheduler, port);
  if (!server) {
    std::cerr << "[Server] Error: Failed to start server on port " << port
              << std::endl;
    return 1;
  }

  // We register our HTTPMuxPipeline as the fallback handler to route all
  // incoming requests dynamically based on their URI path.
  server->register_fallback_handler(
      [](const synapse::HTTPRequest& request) -> synapse::HTTPResponse {
        std::promise<synapse::HTTPResponse> promise;
        auto future = promise.get_future();

        HTTPContext ctx{"ServerCtx"};
        HTTPMuxPipeline pipeline(&ctx, [&promise](uint64_t, synapse::HTTPResponse res) {
          promise.set_value(std::move(res));
        });

        pipeline.on_data(1, request);
        return future.get();
      });

  std::cout << "[Server] Multiplexer router running on port " << port
            << std::endl;

  // 2. Setup Client requests
  auto perform_request = [&](const std::string& path) {
    std::promise<void> p;
    auto f = p.get_future();

    synapse::HTTPRequest req;
    req.method = synapse::HTTPMethod::Get;
    req.request_uri = "http://localhost:" + std::to_string(port) + path;

    std::cout << "[Client] Requesting " << req.request_uri << "..."
              << std::endl;

    synapse::open_http(
        &scheduler, std::move(req), [&](const synapse::HTTPResponse& response) {
          std::cout << "[Client] Response for " << path
                    << ": Status=" << response.status_code << std::endl;
          for (const auto& [k, v] : response.headers) {
            std::cout << "         Header: " << k << ": " << v << std::endl;
          }
          if (std::holds_alternative<std::string>(response.body)) {
            std::cout << "         Body: "
                      << std::get<std::string>(response.body) << std::endl;
          }
          p.set_value();
        });

    return f.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  };

  // Small delay for server bind
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Request hello route
  perform_request("/hello");
  std::cout << std::endl;

  // Request status route
  perform_request("/status");
  std::cout << std::endl;

  // Request invalid route (should trigger 404 error generator)
  perform_request("/invalid");
  std::cout << std::endl;

  std::cout << "HTTP Multiplexer Example finished successfully." << std::endl;
  return 0;
}
