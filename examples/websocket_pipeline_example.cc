#include <synapse/http_server.h>
#include <synapse/pipeline.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket.h>
#include <synapse/websocket_pipeline.h>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace synapse {

// Define a simple middleware that prints message transitions.
struct LogMiddleware {
  struct SessionContext {
    int message_count = 0;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next,
                          Respond respond) {
    auto& session = pipeline->template get_session_state<LogMiddleware>();
    session.message_count++;
    std::string msg(data.begin(), data.end());
    std::cout << "[Middleware] Inbound message #" << session.message_count
              << ": " << msg << std::endl;
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            std::vector<uint8_t> res, Next next) {
    std::string msg(res.begin(), res.end());
    std::cout << "[Middleware] Outbound message response: " << msg << std::endl;
    next(std::move(res));
  }
};

// Define the server pipeline handler.
struct ServerPipelineContext {};

class ServerWebSocketPipeline
    : public PipelineHandler<ServerWebSocketPipeline, ServerPipelineContext,
                             std::vector<uint8_t>, LogMiddleware> {
 public:
  template <typename Responder>
  ServerWebSocketPipeline(ServerPipelineContext* ctx, Responder responder)
      : PipelineHandler(ctx, std::move(responder)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    // Echo the data back.
    respond(std::move(data));
  }
};

// Define the client-side pipeline.
class ClientPipeline {
 public:
  ClientPipeline(std::function<void(std::vector<uint8_t>)> responder,
                 std::promise<std::string>& response_promise)
      : responder_(std::move(responder)),
        response_promise_(response_promise) {}

  void on_data(std::vector<uint8_t> data) {
    std::string msg(data.begin(), data.end());
    std::cout << "[Client] Received: " << msg << std::endl;
    response_promise_.set_value(msg);
  }

  void send(const std::string& msg) {
    responder_(std::vector<uint8_t>(msg.begin(), msg.end()));
  }

 private:
  std::function<void(std::vector<uint8_t>)> responder_;
  std::promise<std::string>& response_promise_;
};

}  // namespace synapse

int main() {
  synapse::ThreadedScheduler server_scheduler;
  synapse::ThreadedScheduler client_scheduler;
  const int port = 40789;
  synapse::ServerPipelineContext server_ctx;

  // 1. Create HTTP/WS Server.
  auto server = synapse::create_http_server(&server_scheduler, port);
  if (!server) {
    std::cerr << "[Server] Failed to create server." << std::endl;
    return 1;
  }

  // 2. Register WebSocket pipeline handler.
  server->register_handler(
      "/ws_example",
      synapse::make_per_connection_websocket_server_pipeline(
          [&server_ctx](auto responder) {
            return std::make_unique<synapse::ServerWebSocketPipeline>(
                &server_ctx, std::move(responder));
          }));

  std::cout << "[Server] Running on port " << port << std::endl;
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // 3. Connect client using make_websocket_client_pipeline.
  std::promise<std::string> response_promise;
  auto response_future = response_promise.get_future();

  std::promise<synapse::ClientPipeline*> client_pipeline_promise;
  auto client_pipeline_future = client_pipeline_promise.get_future();

  auto inner_client_factory = [&client_pipeline_promise,
                               &response_promise](auto responder) {
    auto p = std::make_unique<synapse::ClientPipeline>(std::move(responder),
                                                       response_promise);
    client_pipeline_promise.set_value(p.get());
    return p;
  };
  auto client_factory =
      synapse::make_websocket_client_pipeline(inner_client_factory);

  std::string url = "ws://127.0.0.1:" + std::to_string(port) + "/ws_example";
  std::cout << "[Client] Connecting to " << url << "..." << std::endl;

  client_scheduler.schedule(
      [&client_scheduler, url, client_factory]() {
        synapse::open_websocket(&client_scheduler, url, std::move(client_factory));
      },
      std::chrono::milliseconds(0));

  // Wait for client pipeline pointer to be set.
  auto* client_pipeline = client_pipeline_future.get();

  // 4. Send a message and wait for the response.
  std::string test_msg = "Hello Synapse!";
  std::cout << "[Client] Sending: " << test_msg << std::endl;
  client_pipeline->send(test_msg);

  if (response_future.wait_for(std::chrono::seconds(5)) ==
      std::future_status::ready) {
    std::cout << "[Client] Verified match: "
              << (response_future.get() == test_msg ? "YES" : "NO")
              << std::endl;
  } else {
    std::cerr << "[Client] Timed out waiting for response." << std::endl;
    return 1;
  }

  std::cout << "WebSocket Pipeline Example finished successfully." << std::endl;
  return 0;
}
