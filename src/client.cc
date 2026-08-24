#include <libwebsockets.h>
#include <synapse/client.h>
#include <synapse/http_client.h>

#include <chrono>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

namespace synapse {

namespace {

static constexpr std::chrono::milliseconds kServiceInterval{1};

struct ConnectionHash {
  using is_transparent = void;

  size_t operator()(const std::unique_ptr<Connection>& ptr) const {
    return std::hash<const Connection*>{}(ptr.get());
  }

  size_t operator()(const Connection* ptr) const {
    return std::hash<const Connection*>{}(ptr);
  }
};

struct ConnectionEqual {
  using is_transparent = void;

  bool operator()(const std::unique_ptr<Connection>& lhs,
                  const std::unique_ptr<Connection>& rhs) const {
    return lhs.get() == rhs.get();
  }

  bool operator()(const std::unique_ptr<Connection>& lhs,
                  const Connection* rhs) const {
    return lhs.get() == rhs;
  }

  bool operator()(const Connection* lhs,
                  const std::unique_ptr<Connection>& rhs) const {
    return lhs == rhs.get();
  }

  bool operator()(const Connection* lhs,
                  const Connection* rhs) const {
    return lhs == rhs;
  }
};

class LWSClient : public Client,
                  public ConnectionManager,
                  public std::enable_shared_from_this<LWSClient> {
 public:
  explicit LWSClient(Scheduler* scheduler) : scheduler_(scheduler) {
    std::memset(&creation_info_, 0, sizeof(creation_info_));
    std::memset(protocols_, 0, sizeof(protocols_));

    protocols_[0] = {"http", &LWSClient::http_callback, 0, 0, 0, this, 0};
    protocols_[1] = {"ws", &LWSClient::ws_callback, 0, 0, 0, this, 0};
    protocols_[2] = LWS_PROTOCOL_LIST_TERM;

    creation_info_.port = CONTEXT_PORT_NO_LISTEN;
    creation_info_.protocols = protocols_;
    creation_info_.gid = -1;
    creation_info_.uid = -1;
    creation_info_.user = this;
    creation_info_.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;

    if (scheduler->scheduler_type() == SchedulerType::kLibEvent) {
      creation_info_.options |= LWS_SERVER_OPTION_LIBEVENT;
    }

    context_ = lws_create_context(&creation_info_);
    if (!context_) {
      return;
    }
    active_ = true;
  }

  void remove(Connection* conn) override {
    std::unique_lock<std::mutex> lock(connections_mutex_);
    if (auto it = connections_.find(conn); it != connections_.end()) {
      connections_.erase(it);
    }
  }

  void service() {
    if (!active_) {
      return;
    }

    std::vector<std::unique_ptr<Connection>> pending;
    {
      std::unique_lock<std::mutex> lock(pending_mutex_);
      pending.swap(pending_connections_);
    }

    for (auto& conn : pending) {
      if (conn) {
        conn->start();
      }
    }

    {
      std::unique_lock<std::mutex> lock(connections_mutex_);
      for (auto& conn : pending) {
        if (conn) {
          connections_.insert(std::move(conn));
        }
      }
    }

    if (context_) {
      lws_service(context_, 0);
    }

    auto self = shared_from_this();
    scheduler_->schedule([self]() { self->service(); }, kServiceInterval);
  }

  ~LWSClient() override {
    if (context_) {
      lws_context_destroy(context_);
    }
  }

  HTTPClient* open_http(HTTPRequest request,
                        std::function<void(const HTTPResponse&)> callback,
                        std::chrono::milliseconds timeout,
                        TimeoutBehavior timeout_behavior) override {
    if (!context_) {
      return nullptr;
    }

    auto client = impl::make_http_client(context_, *this, std::move(request),
                                         std::move(callback));

    auto* client_raw = client.get();
    {
      std::unique_lock<std::mutex> lock(pending_mutex_);
      pending_connections_.push_back(std::move(client));
    }
    if (context_) {
      lws_cancel_service(context_);
    }
    return client_raw;
  }

  WebSocketClient* open_websocket(const std::string& url,
                                  WebSocketConnectionFactory factory,
                                  std::chrono::milliseconds timeout,
                                  TimeoutBehavior timeout_behavior) override {
    return nullptr;
  }

 private:
  static int http_callback(lws* wsi, enum lws_callback_reasons reason,
                           void* user, void* in, size_t len) {
    return 0;
  }

  static int ws_callback(lws* wsi, enum lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    return 0;
  }

  Scheduler* scheduler_;
  bool active_ = false;
  lws_context_creation_info creation_info_;
  lws_context* context_ = nullptr;
  lws_protocols protocols_[3];

  std::mutex pending_mutex_;
  std::vector<std::unique_ptr<Connection>> pending_connections_;

  std::mutex connections_mutex_;
  std::unordered_set<std::unique_ptr<Connection>, ConnectionHash,
                     ConnectionEqual>
      connections_;
};

}  // namespace

std::unique_ptr<Client> create_client(Scheduler* scheduler) {
  return std::make_unique<LWSClient>(scheduler);
}

}  // namespace synapse
