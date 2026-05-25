#include <synapse/http_client.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>

int main() {
  synapse::ThreadedScheduler scheduler;
  const int port = 40789;
  std::atomic<bool> should_exit{false};

  // 1. Setup Server
  synapse::HTTPServer server(&scheduler, port);

  server.register_handler("/hello", [](const synapse::HTTPRequest& request) {
    synapse::HTTPResponse response;
    response.status_code = 200;
    response.headers["Content-Type"] = "text/plain";
    response.body = std::string("Hello from Synapse Basic Example!");
    return response;
  });

  server.register_handler(
      "/exit", [&should_exit](const synapse::HTTPRequest& request) {
        std::cout << "[Server] Exit request received." << std::endl;
        should_exit = true;
        synapse::HTTPResponse response;
        response.status_code = 200;
        response.body = std::string("Exiting...");
        return response;
      });

  std::cout << "[Server] Running on port " << port << std::endl;

  // 2. Setup Client Logic
  // We use a helper to perform requests sequentially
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
          std::cout << "[Client] Response for " << path << ": "
                    << response.status_code << std::endl;
          if (std::holds_alternative<std::string>(response.body)) {
            std::cout << "[Client] Body: "
                      << std::get<std::string>(response.body) << std::endl;
          }
          p.set_value();
        });

    return f.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  };

  // Small delay for server to bind
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Request /hello
  if (!perform_request("/hello")) {
    std::cerr << "[Client] Error: /hello request timed out." << std::endl;
    return 1;
  }

  // Request /exit
  if (!perform_request("/exit")) {
    std::cerr << "[Client] Error: /exit request timed out." << std::endl;
    return 1;
  }

  // 3. Wait for server loop to potentially process the exit flag
  // In this simple example, we can just exit main.
  // The scheduler and server will be destroyed by RAII.

  std::cout << "HTTP Basic Example finished successfully." << std::endl;
  return 0;
}
