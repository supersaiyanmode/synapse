#ifndef SYNAPSE_UDP_H_
#define SYNAPSE_UDP_H_

#include <synapse/scheduler.h>

#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace synapse {

struct UDPEndpoint {
  std::string ip;
  uint16_t port;

  bool operator==(const UDPEndpoint& other) const {
    return ip == other.ip && port == other.port;
  }
};

using UDPReceiver =
    std::function<void(UDPEndpoint sender, std::vector<uint8_t> payload)>;

struct UDPSocket {
  virtual ~UDPSocket() = default;
  virtual void send_to(const UDPEndpoint& target,
                       std::vector<uint8_t> data) = 0;
};

std::unique_ptr<UDPSocket> create_udp_socket(Scheduler* scheduler, int port,
                                             UDPReceiver receiver);

std::unique_ptr<UDPSocket> create_udp_socket(Scheduler* scheduler,
                                             UDPReceiver receiver);

}  // namespace synapse

#endif  // SYNAPSE_UDP_H_
