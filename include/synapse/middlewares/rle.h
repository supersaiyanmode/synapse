#ifndef SYNAPSE_COMPONENTS_RLE_H_
#define SYNAPSE_COMPONENTS_RLE_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace synapse {

namespace impl {

class RLEReader {
 public:
  virtual ~RLEReader() = default;
  virtual bool feed(std::vector<uint8_t>& data) = 0;
  virtual std::vector<uint8_t> consume() = 0;
};

class RLEWriter {
 public:
  virtual ~RLEWriter() = default;
  virtual std::vector<uint8_t> encode(const std::vector<uint8_t>& data) = 0;
};

std::unique_ptr<RLEReader> create_rle_reader(std::size_t length_size);
std::unique_ptr<RLEWriter> create_rle_writer(std::size_t length_size);

}  // namespace impl

template <std::size_t LengthSize = 4>
struct RLE {
  RLE()
      : reader_(impl::create_rle_reader(LengthSize)),
        writer_(impl::create_rle_writer(LengthSize)) {}

  template <typename Pipeline, typename Next, typename Respond>
  void preprocess_request(Pipeline* pipeline, uint64_t token,
                          std::vector<uint8_t> data, Next next,
                          Respond respond) {
    while (reader_->feed(data)) {
      next(reader_->consume());
    }
  }

  template <typename Pipeline, typename Next, typename Input>
  void postprocess_response(Pipeline* pipeline, uint64_t token, Input&& data,
                            Next next) {
    next(writer_->encode(std::forward<Input>(data)));
  }

  std::unique_ptr<impl::RLEReader> reader_;
  std::unique_ptr<impl::RLEWriter> writer_;
};

}  // namespace synapse

#endif  // SYNAPSE_COMPONENTS_RLE_H_
