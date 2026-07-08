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
    std::cout << "[Middleware] Outbound response: " << msg << std::endl;
    next(std::move(res));
  }
};

// --- Server Pipeline ---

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
    respond(std::move(data));
  }
};

// --- Client Pipeline ---

struct ClientPipelineContext {
  std::promise<std::string>* response_promise = nullptr;
};

class ClientWebSocketPipeline
    : public PipelineHandler<ClientWebSocketPipeline, ClientPipelineContext,
                             std::vector<uint8_t>, LogMiddleware> {
 public:
  template <typename Responder>
  ClientWebSocketPipeline(ClientPipelineContext* ctx, Responder responder)
      : PipelineHandler(ctx, std::move(responder)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    std::string msg(data.begin(), data.end());
    std::cout << "[Client] Received: " << msg << std::endl;
    global_ctx()->response_promise->set_value(msg);
  }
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

  // 2. Register server-side WebSocket pipeline.
  server->register_handler(
      "/ws_example",
      synapse::make_per_connection_websocket_server_pipeline(
          [&server_ctx](auto responder) {
            return std::make_unique<synapse::ServerWebSocketPipeline>(
                &server_ctx, std::move(responder));
          }));

  std::cout << "[Server] Running on port " << port << std::endl;
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // 3. Connect client with its own pipeline.
  std::promise<std::string> response_promise;
  auto response_future = response_promise.get_future();

  synapse::ClientPipelineContext client_ctx;
  client_ctx.response_promise = &response_promise;

  std::promise<synapse::ClientWebSocketPipeline*> client_pipeline_promise;
  auto client_pipeline_future = client_pipeline_promise.get_future();

  auto client_factory = synapse::make_websocket_client_pipeline(
      [&client_ctx, &client_pipeline_promise](auto responder) {
        auto p = std::make_unique<synapse::ClientWebSocketPipeline>(
            &client_ctx, std::move(responder));
        client_pipeline_promise.set_value(p.get());
        return p;
      });

  std::string url = "ws://127.0.0.1:" + std::to_string(port) + "/ws_example";
  std::cout << "[Client] Connecting to " << url << "..." << std::endl;

  client_scheduler.schedule(
      [&client_scheduler, url, client_factory]() {
        synapse::open_websocket(&client_scheduler, url,
                                std::move(client_factory));
      },
      std::chrono::milliseconds(0));

  auto* client_pipeline = client_pipeline_future.get();

  // 4. Send a message through the client pipeline and wait for the response.
  std::string test_msg = "Hello Synapse!";
  std::cout << "[Client] Sending: " << test_msg << std::endl;
  client_pipeline->send_data(
      std::vector<uint8_t>(test_msg.begin(), test_msg.end()));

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
