#include <synapse/components/rle.h>
#include <synapse/websocket_pipeline.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

#include "synapse_test_fixture.h"

namespace synapse {

namespace {

struct RLEContext {};

struct StringConverter {
  template <typename Next, typename Respond>
  void preprocess_request(RLEContext*, std::vector<uint8_t> data, Next next,
                          Respond) {
    next(std::string(data.begin(), data.end()));
  }

  template <typename Next>
  void postprocess_response(RLEContext*, std::string res, Next next) {
    next(std::vector<uint8_t>{res.begin(), res.end()});
  }
};

class RLEClientHandler : public PipelineHandler<RLEClientHandler, RLEContext,
                                                RLE<4>, StringConverter> {
 public:
  using Base =
      PipelineHandler<RLEClientHandler, RLEContext, RLE<4>, StringConverter>;

  RLEClientHandler(WebSocketConnection conn)
      : Base(std::move(conn), &owned_ctx_) {}

  template <typename Respond>
  void handle(std::string msg, Respond) {
    std::lock_guard<std::mutex> lock(mutex_);
    responses_.push_back(std::move(msg));
    cv_.notify_all();
  }

  std::vector<std::string> wait_for_messages(size_t n) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (!cv_.wait_for(lock, std::chrono::seconds(5),
                      [this, n] { return responses_.size() >= n; })) {
      return {};
    }

    std::vector<std::string> batch;
    for (size_t i = 0; i < n; ++i) {
      batch.push_back(std::move(responses_.front()));
      responses_.pop_front();
    }
    return batch;
  }

  void send_raw(std::vector<uint8_t> data) {
    this->conn_.send(std::move(data));
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::string> responses_;
  RLEContext owned_ctx_;
};

class RLEIntegrationHandler
    : public PipelineHandler<RLEIntegrationHandler, RLEContext, RLE<4>,
                             StringConverter> {
 public:
  explicit RLEIntegrationHandler(WebSocketConnection conn)
      : PipelineHandler(std::move(conn), &owned_ctx_) {}

  template <typename Respond>
  void handle(std::string data, Respond respond) {
    respond("Echo: " + data);
    this->send_data("ServerInitiated: " + data);
  }

 private:
  RLEContext owned_ctx_;
};

}  // namespace

class RLETest : public SynapseCommonFixture {
 protected:
  void SetUp() override {
    SynapseCommonFixture::SetUp();
    server_->register_handler(
        "/rle",
        std::make_unique<WebSocketController>([](WebSocketConnection conn) {
          return std::make_unique<RLEIntegrationHandler>(std::move(conn));
        }));
  }

  struct Connection {
    RLEClientHandler* handler;
  };

  Connection Connect() {
    auto* handler =
        connect<RLEClientHandler>("/rle", [](WebSocketConnection conn) {
          return std::make_unique<RLEClientHandler>(std::move(conn));
        });

    return {handler};
  }
};

TEST_F(RLETest, FullFlow) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);

  c.handler->send_data(std::string("hello"));

  auto msgs = c.handler->wait_for_messages(2);
  ASSERT_EQ(msgs.size(), 2);
  EXPECT_EQ(msgs[0], "Echo: hello");
  EXPECT_EQ(msgs[1], "ServerInitiated: hello");
}

TEST_F(RLETest, MultipleMessagesInOnePacket) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);

  std::string m1 = "msg1";
  std::string m2 = "message2";

  std::vector<uint8_t> packet;
  for (const auto& m : {m1, m2}) {
    size_t start = packet.size();
    packet.resize(start + 4 + m.size());
    uint32_t len = static_cast<uint32_t>(m.size());
    packet[start + 0] = (len >> 24) & 0xFF;
    packet[start + 1] = (len >> 16) & 0xFF;
    packet[start + 2] = (len >> 8) & 0xFF;
    packet[start + 3] = len & 0xFF;
    std::copy(m.begin(), m.end(), packet.begin() + start + 4);
  }

  c.handler->send_raw(std::move(packet));

  auto msgs = c.handler->wait_for_messages(4);
  ASSERT_EQ(msgs.size(), 4);
  EXPECT_EQ(msgs[0], "Echo: msg1");
  EXPECT_EQ(msgs[1], "ServerInitiated: msg1");
  EXPECT_EQ(msgs[2], "Echo: message2");
  EXPECT_EQ(msgs[3], "ServerInitiated: message2");
}

TEST_F(RLETest, FragmentedMessages) {
  auto c = Connect();
  ASSERT_NE(c.handler, nullptr);

  // Send "hello" in 3 chunks
  std::vector<uint8_t> chunk1 = {0, 0};
  c.handler->send_raw(std::move(chunk1));

  std::vector<uint8_t> chunk2 = {0, 5, 'h', 'e'};
  c.handler->send_raw(std::move(chunk2));

  std::vector<uint8_t> chunk3 = {'l', 'l', 'o'};
  c.handler->send_raw(std::move(chunk3));

  auto msgs = c.handler->wait_for_messages(2);
  ASSERT_EQ(msgs.size(), 2);
  EXPECT_EQ(msgs[0], "Echo: hello");
  EXPECT_EQ(msgs[1], "ServerInitiated: hello");
}

}  // namespace synapse
