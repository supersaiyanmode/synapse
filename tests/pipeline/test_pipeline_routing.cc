/**
 * @file test_pipeline_routing.cc
 * @brief In-depth tests for byte-based pipeline routing components.
 *
 * Common Setup:
 * - Byte-based Multiplexer:
 *   - Route<1, HandlerA> and Route<2, HandlerB>.
 *   - Extractor: ByteExtractor (first byte is route key, rest is payload).
 *   - Reattacher: ByteReattacher (reattaches route key byte).
 *   - ErrorGenerator: MuxErrorGenerator (returns "error:invalid_route").
 */

#include <gtest/gtest.h>
#define private public
#include <synapse/middlewares/router.h>
#include <synapse/pipeline.h>
#undef private

#include <string>
#include <vector>

namespace synapse {
namespace {

struct ConnectionContext {
  std::string auth;
  int request_counter = 0;
};

class PipelineA
    : public PipelineHandler<PipelineA, ConnectionContext, std::string> {
 public:
  PipelineA(ConnectionContext* ctx, FinalOut out)
      : PipelineHandler(ctx, std::move(out)) {}

  void handle(uint64_t, std::string data, Respond respond) {
    respond(data + " -> Route A");
  }
};

class PipelineB
    : public PipelineHandler<PipelineB, ConnectionContext, std::string> {
 public:
  PipelineB(ConnectionContext* ctx, FinalOut out)
      : PipelineHandler(ctx, std::move(out)) {}

  void handle(uint64_t, std::string data, Respond respond) {
    respond(data + " -> Route B");
    send_data(data + " -> Route B (async)");
  }
};

struct ByteExtractor {
  static std::pair<uint8_t, std::string> extract(std::vector<uint8_t> data) {
    if (data.empty()) return {0, ""};
    uint8_t key = data[0];
    std::string payload(data.begin() + 1, data.end());
    return {key, payload};
  }
};

struct ByteReattacher {
  static std::vector<uint8_t> reattach(uint8_t key, std::string res) {
    std::vector<uint8_t> out;
    out.push_back(key);
    out.insert(out.end(), res.begin(), res.end());
    return out;
  }
};

struct MuxErrorGenerator {
  static std::vector<uint8_t> generate(uint8_t key) {
    std::string err = "error:invalid_route";
    return std::vector<uint8_t>(err.begin(), err.end());
  }
};

class MuxPipelineHandler
    : public PipelineHandler<
          MuxPipelineHandler, ConnectionContext, std::vector<uint8_t>,
          Router<ByteExtractor, ByteReattacher, MuxErrorGenerator,
                 Route<1, PipelineA>, Route<2, PipelineB>>> {
 public:
  using ContextType = ConnectionContext;
  MuxPipelineHandler(std::function<void(uint64_t, std::vector<uint8_t>)> out)
      : PipelineHandler<MuxPipelineHandler, ConnectionContext,
                        std::vector<uint8_t>,
                        Router<ByteExtractor, ByteReattacher, MuxErrorGenerator,
                               Route<1, PipelineA>, Route<2, PipelineB>>>(
            &owned_ctx_, std::move(out)) {}

  template <typename Respond>
  void handle(uint64_t token, std::vector<uint8_t> data, Respond respond) {
    respond(std::move(data));
  }

 private:
  ConnectionContext owned_ctx_;
};

class MuxTest : public ::testing::Test {};

TEST_F(MuxTest, MuxRouteA) {
  std::vector<uint8_t> response;
  MuxPipelineHandler handler(
      [&response](uint64_t, std::vector<uint8_t> data) { response = data; });
  handler.start();

  std::vector<uint8_t> input = {1, 'h', 'e', 'l', 'l', 'o'};
  handler.on_data_impl(0, std::move(input));

  ASSERT_FALSE(response.empty());
  EXPECT_EQ(response[0], 1);
  std::string response_payload(response.begin() + 1, response.end());
  EXPECT_EQ(response_payload, "hello -> Route A");
}

TEST_F(MuxTest, MuxRouteB) {
  std::vector<std::vector<uint8_t>> responses;
  MuxPipelineHandler handler([&responses](uint64_t, std::vector<uint8_t> data) {
    responses.push_back(std::move(data));
  });
  handler.start();

  std::vector<uint8_t> input = {2, 'w', 'o', 'r', 'l', 'd'};
  handler.on_data_impl(0, std::move(input));

  ASSERT_EQ(responses.size(), 2);

  EXPECT_EQ(responses[0][0], 2);
  std::string first_payload(responses[0].begin() + 1, responses[0].end());
  EXPECT_EQ(first_payload, "world -> Route B");

  EXPECT_EQ(responses[1][0], 2);
  std::string second_payload(responses[1].begin() + 1, responses[1].end());
  EXPECT_EQ(second_payload, "world -> Route B (async)");
}

TEST_F(MuxTest, MuxInvalidRoute) {
  std::vector<uint8_t> response;
  MuxPipelineHandler handler(
      [&response](uint64_t, std::vector<uint8_t> data) { response = data; });
  handler.start();

  std::vector<uint8_t> input = {99, 't', 'e', 's', 't'};
  handler.on_data_impl(0, std::move(input));

  std::string response_str(response.begin(), response.end());
  EXPECT_EQ(response_str, "error:invalid_route");
}

}  // namespace
}  // namespace synapse
