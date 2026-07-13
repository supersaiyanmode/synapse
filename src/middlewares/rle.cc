#include <synapse/middlewares/rle.h>

#include <algorithm>
#include <cstdint>
#include <optional>

namespace synapse {

namespace {

uint32_t buffer_to_uint32(const uint8_t* buffer, std::size_t size) {
  uint32_t value = 0;
  for (std::size_t i = 0; i < size; ++i) {
    value = (value << 8) | buffer[i];
  }
  return value;
}

void uint32_to_buffer(uint32_t value, uint8_t* buffer, std::size_t size) {
  for (std::size_t i = 0; i < size; ++i) {
    buffer[size - 1 - i] = static_cast<uint8_t>(value & 0xFF);
    value >>= 8;
  }
}

class BufferedReader {
 public:
  explicit BufferedReader(uint32_t payload_size) : remaining_(payload_size) {
    buffer_.reserve(payload_size);
  }

  bool feed(std::vector<uint8_t>& data) {
    if (remaining_ == 0) return true;

    size_t to_consume = std::min(static_cast<size_t>(remaining_), data.size());
    if (to_consume > 0) {
      buffer_.insert(buffer_.end(), data.begin(), data.begin() + to_consume);
      data.erase(data.begin(), data.begin() + to_consume);
      remaining_ -= to_consume;
    }

    return remaining_ == 0;
  }

  std::vector<uint8_t>& data() { return buffer_; }

 private:
  std::vector<uint8_t> buffer_;
  uint32_t remaining_;
};

class RLEReaderImpl : public impl::RLEReader {
 public:
  explicit RLEReaderImpl(std::size_t length_size) : length_size_(length_size) {
    reset();
  }

  bool feed(std::vector<uint8_t>& data) override {
    if (state_ == State::kReadingLength) {
      if (length_reader_->feed(data)) {
        uint32_t payload_size =
            buffer_to_uint32(length_reader_->data().data(), length_size_);

        payload_reader_.emplace(payload_size);
        state_ = State::kReadingPayload;

        if (!data.empty()) {
          return feed(data);
        }
      }
    }

    if (state_ == State::kReadingPayload) {
      if (payload_reader_->feed(data)) {
        return true;
      }
    }

    return false;
  }

  std::vector<uint8_t> consume() override {
    std::vector<uint8_t> result = std::move(payload_reader_->data());
    reset();
    return result;
  }

 private:
  enum class State { kReadingLength, kReadingPayload };

  void reset() {
    state_ = State::kReadingLength;
    length_reader_.emplace(static_cast<uint32_t>(length_size_));
    payload_reader_.reset();
  }

  std::size_t length_size_;
  State state_;
  std::optional<BufferedReader> length_reader_;
  std::optional<BufferedReader> payload_reader_;
};

class RLEWriterImpl : public impl::RLEWriter {
 public:
  explicit RLEWriterImpl(std::size_t length_size) : length_size_(length_size) {}

  std::vector<uint8_t> encode(const std::vector<uint8_t>& data) override {
    std::vector<uint8_t> result(length_size_ + data.size());
    uint32_to_buffer(static_cast<uint32_t>(data.size()), result.data(),
                     length_size_);
    std::copy(data.begin(), data.end(), result.begin() + length_size_);
    return result;
  }

 private:
  std::size_t length_size_;
};

}  // namespace

namespace impl {

std::unique_ptr<RLEReader> create_rle_reader(std::size_t length_size) {
  return std::make_unique<RLEReaderImpl>(length_size);
}

std::unique_ptr<RLEWriter> create_rle_writer(std::size_t length_size) {
  return std::make_unique<RLEWriterImpl>(length_size);
}

}  // namespace impl

}  // namespace synapse
