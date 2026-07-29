/**
 * @file test_rle_pipeline.cc
 * @brief Integration tests for Run-Length-Encoded framing middleware within a
 * pipeline.
 *
 * Common Setup:
 * - RLEIntegrationHandler: uses a pipeline composed of RLE<4> framing and
 * StringConverter.
 * - RLE<4> parses 4-byte big-endian length prefix.
 * - The handler echoes messages and sends server-initiated notifications.
 */

#include <gtest/gtest.h>
#include <synapse/middlewares/rle.h>
#include <synapse/pipeline.h>

#include <algorithm>
#include <string>
#include <vector>

namespace synapse {

struct RLEContext {};

struct StringConverter {
  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next, Respond) {
    next(std::string(data.begin(), data.end()));
  }

  template <typename Pipeline, typename Next>
  void postprocess_response(Pipeline* pipeline, uint64_t token, std::string res,
                            Next next) {
    next(std::vector<uint8_t>{res.begin(), res.end()});
  }
};

class RLEIntegrationHandler
    : public PipelineHandler<RLEIntegrationHandler, RLEContext,
                             std::vector<uint8_t>, RLE<4>, StringConverter> {
 public:
  using ContextType = RLEContext;
  RLEIntegrationHandler(std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler<RLEIntegrationHandler, RLEContext, std::vector<uint8_t>,
                        RLE<4>, StringConverter>(&owned_ctx_, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::string data, Respond respond) {
    respond("Echo: " + data);
    this->send_data("ServerInitiated: " + data);
  }

 private:
  RLEContext owned_ctx_;
};

static std::vector<uint8_t> make_rle_packet(const std::string& payload) {
  std::vector<uint8_t> packet(4 + payload.size());
  uint32_t len = static_cast<uint32_t>(payload.size());
  packet[0] = (len >> 24) & 0xFF;
  packet[1] = (len >> 16) & 0xFF;
  packet[2] = (len >> 8) & 0xFF;
  packet[3] = len & 0xFF;
  std::copy(payload.begin(), payload.end(), packet.begin() + 4);
  return packet;
}

class RLETest : public ::testing::Test {};

TEST_F(RLETest, FullFlow) {
  std::vector<std::vector<uint8_t>> msgs;
  RLEIntegrationHandler handler([&msgs](uint64_t, std::vector<uint8_t> data) {
    msgs.push_back(std::move(data));
  });

  handler.on_data(1, make_rle_packet("hello"));

  ASSERT_EQ(msgs.size(), 2);

  std::vector<uint8_t> echo_payload(msgs[0].begin() + 4, msgs[0].end());
  EXPECT_EQ(std::string(echo_payload.begin(), echo_payload.end()),
            "Echo: hello");

  std::vector<uint8_t> init_payload(msgs[1].begin() + 4, msgs[1].end());
  EXPECT_EQ(std::string(init_payload.begin(), init_payload.end()),
            "ServerInitiated: hello");
}

TEST_F(RLETest, MultipleMessagesInOnePacket) {
  std::vector<std::vector<uint8_t>> msgs;
  RLEIntegrationHandler handler([&msgs](uint64_t, std::vector<uint8_t> data) {
    msgs.push_back(std::move(data));
  });

  std::vector<uint8_t> packet = make_rle_packet("msg1");
  auto p2 = make_rle_packet("message2");
  packet.insert(packet.end(), p2.begin(), p2.end());

  handler.on_data(1, std::move(packet));

  ASSERT_EQ(msgs.size(), 4);

  std::vector<uint8_t> p1(msgs[0].begin() + 4, msgs[0].end());
  EXPECT_EQ(std::string(p1.begin(), p1.end()), "Echo: msg1");

  std::vector<uint8_t> p2_msg(msgs[1].begin() + 4, msgs[1].end());
  EXPECT_EQ(std::string(p2_msg.begin(), p2_msg.end()), "ServerInitiated: msg1");

  std::vector<uint8_t> p3(msgs[2].begin() + 4, msgs[2].end());
  EXPECT_EQ(std::string(p3.begin(), p3.end()), "Echo: message2");

  std::vector<uint8_t> p4(msgs[3].begin() + 4, msgs[3].end());
  EXPECT_EQ(std::string(p4.begin(), p4.end()), "ServerInitiated: message2");
}

TEST_F(RLETest, FragmentedMessages) {
  std::vector<std::vector<uint8_t>> msgs;
  RLEIntegrationHandler handler([&msgs](uint64_t, std::vector<uint8_t> data) {
    msgs.push_back(std::move(data));
  });

  // Send "hello" in 3 chunks
  std::vector<uint8_t> chunk1 = {0, 0};
  handler.on_data(1, std::move(chunk1));
  EXPECT_EQ(msgs.size(), 0);

  std::vector<uint8_t> chunk2 = {0, 5, 'h', 'e'};
  handler.on_data(2, std::move(chunk2));
  EXPECT_EQ(msgs.size(), 0);

  std::vector<uint8_t> chunk3 = {'l', 'l', 'o'};
  handler.on_data(3, std::move(chunk3));

  ASSERT_EQ(msgs.size(), 2);

  std::vector<uint8_t> echo_payload(msgs[0].begin() + 4, msgs[0].end());
  EXPECT_EQ(std::string(echo_payload.begin(), echo_payload.end()),
            "Echo: hello");

  std::vector<uint8_t> init_payload(msgs[1].begin() + 4, msgs[1].end());
  EXPECT_EQ(std::string(init_payload.begin(), init_payload.end()),
            "ServerInitiated: hello");
}

}  // namespace synapse
