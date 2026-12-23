#include <arpa/inet.h>
#include <libwebsockets.h>
#include <synapse/udp.h>
#include <sys/socket.h>

#include <cstring>
#include <future>
#include <mutex>
#include <queue>

namespace synapse {

namespace {

static constexpr std::chrono::milliseconds kServiceInterval{1};

struct OutboundMessage {
  UDPEndpoint target;
  std::vector<uint8_t> data;
};

class UDPSocketImpl : public std::enable_shared_from_this<UDPSocketImpl> {
 public:
  UDPSocketImpl(Scheduler* scheduler, int port, UDPReceiver receiver)
      : scheduler_(scheduler), port_(port), receiver_(std::move(receiver)) {}

  ~UDPSocketImpl() { stop(); }

  bool start() {
    struct lws_context_creation_info info;
    std::memset(&info, 0, sizeof(info));
    info.port = CONTEXT_PORT_NO_LISTEN;
    info.protocols = protocols_;
    info.user = this;
    info.gid = -1;
    info.uid = -1;
    info.options = LWS_SERVER_OPTION_EXPLICIT_VHOSTS;

    context_ = lws_create_context(&info);
    if (!context_) return false;

    struct lws_context_creation_info vhost_info;
    std::memset(&vhost_info, 0, sizeof(vhost_info));
    vhost_info.port = CONTEXT_PORT_NO_LISTEN;
    vhost_info.protocols = protocols_;
    vhost_info.options = LWS_SERVER_OPTION_ONLY_RAW;

    vhost_ = lws_create_vhost(context_, &vhost_info);
    if (!vhost_) {
      lws_context_destroy(context_);
      context_ = nullptr;
      return false;
    }

    wsi_ = lws_create_adopt_udp(vhost_, "0.0.0.0", port_, LWS_CAUDP_BIND,
                                "synapse-udp", nullptr, nullptr, nullptr,
                                nullptr, nullptr);
    if (!wsi_) {
      lws_context_destroy(context_);
      context_ = nullptr;
      return false;
    }

    running_ = true;
    schedule_service();
    return true;
  }

  void send_to(const UDPEndpoint& target, std::vector<uint8_t> data) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!running_) return;
      outbound_queue_.push({target, std::move(data)});
    }
    if (context_) lws_cancel_service(context_);
  }

  void stop() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!running_) return;
      running_ = false;
    }
    if (context_) lws_cancel_service(context_);
  }

  void service() {
    bool should_continue = true;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!running_) {
        if (context_) {
          lws_context_destroy(context_);
          context_ = nullptr;
          wsi_ = nullptr;
        }
        should_continue = false;
      }
    }

    if (should_continue && context_) {
      lws_service(context_, -1);
      schedule_service();
    }
  }

 private:
  void schedule_service() {
    auto self = shared_from_this();
    scheduler_->schedule([self]() { self->service(); }, kServiceInterval);
  }

  static int callback_udp(lws* wsi, enum lws_callback_reasons reason,
                          void* user, void* in, size_t len) {
    auto* context = lws_get_context(wsi);
    auto* self = static_cast<UDPSocketImpl*>(lws_context_user(context));
    if (!self) return 0;

    switch (reason) {
      case LWS_CALLBACK_EVENT_WAIT_CANCELLED:
        if (self->wsi_) lws_callback_on_writable(self->wsi_);
        break;
      case LWS_CALLBACK_RAW_RX: {
        const struct lws_udp* udp = lws_get_udp(wsi);
        if (!udp) break;

        UDPEndpoint sender;
        char ip[128];
        lws_sa46_write_numeric_address(const_cast<lws_sockaddr46*>(&udp->sa46),
                                       ip, sizeof(ip));
        sender.ip = ip;
        sender.port = ntohs(udp->sa46.sa4.sin_port);

        std::vector<uint8_t> payload(reinterpret_cast<uint8_t*>(in),
                                     reinterpret_cast<uint8_t*>(in) + len);
        self->receiver_(std::move(sender), std::move(payload));
        break;
      }

      case LWS_CALLBACK_RAW_WRITEABLE: {
        std::lock_guard<std::mutex> lock(self->mutex_);
        while (!self->outbound_queue_.empty()) {
          auto msg = std::move(self->outbound_queue_.front());
          self->outbound_queue_.pop();

          lws_sockaddr46 sa46;
          std::memset(&sa46, 0, sizeof(sa46));
          lws_sa46_parse_numeric_address(msg.target.ip.c_str(), &sa46);
          sa46.sa4.sin_port = htons(msg.target.port);

          sendto(lws_get_socket_fd(wsi), msg.data.data(), msg.data.size(), 0,
                 reinterpret_cast<struct sockaddr*>(&sa46.sa4),
                 sizeof(sa46.sa4));
        }
        break;
      }
      default:
        break;
    }
    return 0;
  }

  static const struct lws_protocols protocols_[];

  Scheduler* scheduler_;
  int port_;
  UDPReceiver receiver_;
  lws_context* context_ = nullptr;
  lws_vhost* vhost_ = nullptr;
  lws* wsi_ = nullptr;
  bool running_ = false;
  std::mutex mutex_;
  std::queue<OutboundMessage> outbound_queue_;
};

const struct lws_protocols UDPSocketImpl::protocols_[] = {
    {"synapse-udp", UDPSocketImpl::callback_udp, 0, 4096, 0, nullptr, 0},
    {nullptr, nullptr, 0, 0, 0, nullptr, 0}};

class UDPSocketWrapper : public UDPSocket {
 public:
  explicit UDPSocketWrapper(std::shared_ptr<UDPSocketImpl> impl)
      : impl_(std::move(impl)) {}
  ~UDPSocketWrapper() override { impl_->stop(); }

  void send_to(const UDPEndpoint& target, std::vector<uint8_t> data) override {
    impl_->send_to(target, std::move(data));
  }

 private:
  std::shared_ptr<UDPSocketImpl> impl_;
};

}  // namespace

std::unique_ptr<UDPSocket> create_udp_socket(Scheduler* scheduler, int port,
                                             UDPReceiver receiver) {
  auto impl =
      std::make_shared<UDPSocketImpl>(scheduler, port, std::move(receiver));

  std::promise<bool> promise;
  auto future = promise.get_future();

  scheduler->schedule([impl, &promise]() { promise.set_value(impl->start()); },
                      std::chrono::milliseconds(0));

  if (future.get()) {
    return std::make_unique<UDPSocketWrapper>(std::move(impl));
  }
  return nullptr;
}

std::unique_ptr<UDPSocket> create_udp_socket(Scheduler* scheduler,
                                             UDPReceiver receiver) {
  return create_udp_socket(scheduler, 0, std::move(receiver));
}

}  // namespace synapse
