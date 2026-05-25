#ifndef SYNAPSE_TEST_FIXTURE_H_
#define SYNAPSE_TEST_FIXTURE_H_

#include <gtest/gtest.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket.h>

#include <future>
#include <memory>
#include <string>

namespace synapse {

class SynapseCommonFixture : public ::testing::Test {
 protected:
  static constexpr int kTestPort = 40789;

  void SetUp() override {
    server_ = create_http_server(&server_scheduler_, kTestPort);
    if (!server_) {
      throw std::runtime_error("Failed to create HTTP server on port " +
                               std::to_string(kTestPort));
    }
  }

  WebSocketConnection new_connection(const std::string& path,
                                     WebSocketConnectionFactory factory) {
    std::string url = "ws://127.0.0.1:" + std::to_string(kTestPort) + path;
    return open_websocket(&client_scheduler_, url, std::move(factory));
  }

  ThreadedScheduler server_scheduler_;
  ThreadedScheduler client_scheduler_;
  std::unique_ptr<HTTPServer> server_;
};

}  // namespace synapse

#endif  // SYNAPSE_TEST_FIXTURE_H_
