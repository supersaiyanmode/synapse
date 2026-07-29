#include <synapse/http_server.h>
#include <synapse/pipeline.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket.h>
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace synapse {

// --- Middleware: Client Auth Negotiation ---
// Demonstrates:
// 1. `on_pipeline_start` is used to automatically initiate the auth handshake.
// 2. Resource management via standard RAII destructor (acts as a stop/cleanup).
struct ClientAuthMiddleware {
  struct SessionContext {
    bool authenticated = false;
  };

  // Constructor acts as initialization
  ClientAuthMiddleware() {
    std::cout << "[ClientAuth] Middleware constructed (RAII Init)\n";
  }

  // Destructor acts as cleanup (pipeline stop)
  ~ClientAuthMiddleware() {
    std::cout << "[ClientAuth] Middleware destroyed (RAII Cleanup/Stop)\n";
  }

  // Hook called immediately when pipeline starts
  template <typename Pipeline, typename Respond>
  void on_pipeline_start(Pipeline* pipeline, uint64_t token, Respond respond) {
    std::cout
        << "[ClientAuth] Pipeline started. Initiating auth handshake...\n";
    // Send auth token over the wire
    std::string handshake_msg = "AUTH:super_secret_token";
    respond(std::vector<uint8_t>(handshake_msg.begin(), handshake_msg.end()));
  }

  // Hook called when pipeline is stopped/destroyed
  template <typename Pipeline>
  void on_pipeline_stop(Pipeline* pipeline, uint64_t token) {
    std::cout << "[ClientAuth] Pipeline stopping (via on_pipeline_stop hook)\n";
  }

  // Inbound data check
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next,
                          Respond respond) {
    auto& session =
        pipeline->template get_session_state<ClientAuthMiddleware>();
    std::string msg(data.begin(), data.end());

    if (!session.authenticated) {
      if (msg == "AUTH_OK") {
        std::cout << "[ClientAuth] Received AUTH_OK. Connection authorized!\n";
        session.authenticated = true;
        // Absorb message (don't call next) since this is handshake control data
        return;
      } else {
        std::cout << "[ClientAuth] Connection not authorized yet. Rejecting: "
                  << msg << "\n";
        return;
      }
    }

    // Handshake done, pass application message to next step
    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            std::vector<uint8_t> res, Next next) {
    next(std::move(res));
  }
};

// --- Middleware: Server Auth Verification ---
struct ServerAuthMiddleware {
  struct SessionContext {
    bool authorized = false;
  };

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next,
                          Respond respond) {
    auto& session =
        pipeline->template get_session_state<ServerAuthMiddleware>();
    std::string msg(data.begin(), data.end());

    if (!session.authorized) {
      if (msg == "AUTH:super_secret_token") {
        std::cout << "[ServerAuth] Received valid credentials. Approving "
                     "connection.\n";
        session.authorized = true;
        respond(std::vector<uint8_t>{'A', 'U', 'T', 'H', '_', 'O', 'K'});
        return;
      } else {
        std::cout << "[ServerAuth] Invalid credentials. Closing/rejecting.\n";
        respond(std::vector<uint8_t>{'A', 'U', 'T', 'H', '_', 'E', 'R', 'R'});
        return;
      }
    }

    next(std::move(data));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token,
                            std::vector<uint8_t> res, Next next) {
    next(std::move(res));
  }

  // Hook called when pipeline is stopped/destroyed
  template <typename Pipeline>
  void on_pipeline_stop(Pipeline* pipeline, uint64_t token) {
    std::cout << "[ServerAuth] Pipeline stopping (via on_pipeline_stop hook)\n";
  }
};

// --- Pipelines ---

struct ServerPipelineContext {};
class ServerPipeline
    : public PipelineHandler<ServerPipeline, ServerPipelineContext,
                             std::vector<uint8_t>, ServerAuthMiddleware> {
 public:
  ServerPipeline(ServerPipelineContext* ctx, FinalOut responder)
      : PipelineHandler(ctx, std::move(responder)) {}

  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    // Echo back application messages
    respond(std::move(data));
  }
};

struct ClientPipelineContext {
  std::promise<std::string>* response_promise = nullptr;
};
class ClientPipeline
    : public PipelineHandler<ClientPipeline, ClientPipelineContext,
                             std::vector<uint8_t>, ClientAuthMiddleware> {
 public:
  ClientPipeline(ClientPipelineContext* ctx, FinalOut responder)
      : PipelineHandler(ctx, std::move(responder)) {}

  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    std::string msg(data.begin(), data.end());
    std::cout << "[Client] App Handled Data: " << msg << "\n";
    if (global_ctx()->response_promise) {
      global_ctx()->response_promise->set_value(msg);
    }
  }
};

}  // namespace synapse

int main() {
  synapse::ThreadedScheduler server_scheduler;
  synapse::ThreadedScheduler client_scheduler;
  const int port = 40789;
  synapse::ServerPipelineContext server_ctx;

  // 1. Start Server
  auto server = synapse::create_http_server(&server_scheduler, port);
  if (!server) {
    std::cerr << "Failed to create server\n";
    return 1;
  }

  server->register_handler(
      "/ws_lifecycle", synapse::make_per_connection_websocket_server_pipeline(
                           [&server_ctx](auto responder) {
                             return std::make_unique<synapse::ServerPipeline>(
                                 &server_ctx, std::move(responder));
                           }));

  std::cout << "[Server] Listening on port " << port << "\n";
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // 2. Setup Client
  std::promise<std::string> response_promise;
  auto response_future = response_promise.get_future();

  synapse::ClientPipelineContext client_ctx;
  client_ctx.response_promise = &response_promise;

  std::promise<synapse::ClientPipeline*> client_pipeline_promise;
  auto client_pipeline_future = client_pipeline_promise.get_future();

  auto client_factory = synapse::make_websocket_client_pipeline(
      [&client_ctx, &client_pipeline_promise](auto responder) {
        auto p = std::make_unique<synapse::ClientPipeline>(
            &client_ctx, std::move(responder));
        client_pipeline_promise.set_value(p.get());
        return p;
      });

  std::string url = "ws://127.0.0.1:" + std::to_string(port) + "/ws_lifecycle";
  std::cout << "[Client] Connecting to " << url << "...\n";

  client_scheduler.schedule(
      [&client_scheduler, url, client_factory]() {
        synapse::open_websocket(&client_scheduler, url,
                                std::move(client_factory));
      },
      std::chrono::milliseconds(0));

  // Wait for client to connect and handshake to complete
  auto* client_pipeline = client_pipeline_future.get();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // 3. Send application data (authorized)
  std::string app_msg = "Hello World!";
  std::cout << "[Client] Sending Application Message: " << app_msg << "\n";
  client_pipeline->send_data(
      std::vector<uint8_t>(app_msg.begin(), app_msg.end()));

  if (response_future.wait_for(std::chrono::seconds(2)) ==
      std::future_status::ready) {
    std::cout << "[Client] Success! Response verified: "
              << response_future.get() << "\n";
  } else {
    std::cerr << "[Client] Timeout/Error waiting for response\n";
  }

  // 4. Cleanup and Shutdown demonstrates Pipeline Stop (RAII destructors)
  std::cout << "[Main] Initiating shutdown/cleanup...\n";
  return 0;
}
