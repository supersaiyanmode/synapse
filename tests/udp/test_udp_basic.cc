/**
 * @file test_udp_basic.cc
 * @brief Tests basic UDP socket operations, sending, receiving, and echoing.
 *
 * Common Setup:
 * - ThreadedScheduler: provides the LWS event loop in a background thread.
 * - Test cases execute E2E data transfer over loopback interface.
 */

#include <gtest/gtest.h>
#include <synapse/threaded_scheduler.h>
#include <synapse/udp.h>

#include <chrono>
#include <future>
#include <vector>

namespace synapse {

class UDPTest : public ::testing::Test {
 protected:
  ThreadedScheduler scheduler_;
};

TEST_F(UDPTest, BasicSendReceive) {
  std::promise<std::vector<uint8_t>> promise;
  auto future = promise.get_future();

  std::vector<uint8_t> expected_payload = {'h', 'e', 'l', 'l', 'o'};

  // Use port 40789 for UDP testing
  auto socket_receiver = create_udp_socket(
      &scheduler_, 40789,
      [&promise](UDPEndpoint sender, std::vector<uint8_t> payload) {
        promise.set_value(std::move(payload));
      });

  ASSERT_NE(socket_receiver, nullptr);

  auto socket_sender =
      create_udp_socket(&scheduler_, [](UDPEndpoint, std::vector<uint8_t>) {});

  ASSERT_NE(socket_sender, nullptr);

  socket_sender->send_to({"127.0.0.1", 40789}, expected_payload);

  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(future.get(), expected_payload);
}

TEST_F(UDPTest, Echo) {
  std::promise<std::vector<uint8_t>> promise;
  auto future = promise.get_future();

  UDPSocket* server_raw = nullptr;
  auto server = create_udp_socket(
      &scheduler_, 40791,
      [&server_raw](UDPEndpoint sender, std::vector<uint8_t> payload) {
        if (server_raw) {
          server_raw->send_to(sender, std::move(payload));
        }
      });
  server_raw = server.get();

  auto client = create_udp_socket(
      &scheduler_,
      [&promise](UDPEndpoint sender, std::vector<uint8_t> payload) {
        promise.set_value(std::move(payload));
      });

  std::vector<uint8_t> msg = {'e', 'c', 'h', 'o'};
  client->send_to({"127.0.0.1", 40791}, msg);

  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_EQ(future.get(), msg);
}

}  // namespace synapse
