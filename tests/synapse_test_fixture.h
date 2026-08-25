#ifndef SYNAPSE_TEST_FIXTURE_H_
#define SYNAPSE_TEST_FIXTURE_H_

#include <gtest/gtest.h>
#include <synapse/client.h>
#include <synapse/http_server.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/websocket.h>

#include <future>
#include <memory>
#include <string>
#include <thread>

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
    client_ = create_client(&client_scheduler_v2_);
    if (!client_) {
      throw std::runtime_error("Failed to create Client");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  void new_connection(const std::string& path,
                      WebSocketConnectionFactory factory) {
    std::string url = "ws://127.0.0.1:" + std::to_string(kTestPort) + path;
    client_scheduler_.schedule(
        [this, url, factory = std::move(factory)]() mutable {
          open_websocket(&client_scheduler_, url, std::move(factory));
        },
        std::chrono::milliseconds(0));
  }

  template <typename HandlerType>
  HandlerType* connect(
      const std::string& path,
      std::function<std::unique_ptr<HandlerType>(WebSocketConnection)>
          factory) {
    auto p = std::make_shared<std::promise<HandlerType*>>();
    auto f = p->get_future();

    new_connection(path, [p, factory = std::move(factory)](
                             WebSocketConnection conn) mutable {
      auto h = factory(std::move(conn));
      auto* ptr = h.get();
      p->set_value(ptr);
      return h;
    });

    if (f.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
      return nullptr;
    }
    return f.get();
  }

  ThreadedScheduler server_scheduler_;
  ThreadedScheduler client_scheduler_v2_;
  ThreadedScheduler client_scheduler_;
  std::unique_ptr<HTTPServer> server_;
  std::unique_ptr<Client> client_;
};

}  // namespace synapse

#endif  // SYNAPSE_TEST_FIXTURE_H_
