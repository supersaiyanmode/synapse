#include <libwebsockets.h>
#include <synapse/client.h>
#include <synapse/http_client.h>
#include <synapse/websocket.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <future>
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

  bool operator()(const Connection* lhs, const Connection* rhs) const {
    return lhs == rhs;
  }
};

class LWSClient : public Client, public ConnectionManager {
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
    creation_info_.timeout_secs = 2;

    if (scheduler->scheduler_type() == SchedulerType::kLibEvent) {
      creation_info_.options |= LWS_SERVER_OPTION_LIBEVENT;
    }

    active_ = true;
    scheduler_->schedule([this]() { service(); }, std::chrono::milliseconds(0));
  }

  void remove(Connection* conn) override {
    std::unique_lock<std::mutex> lock(connections_mutex_);
    auto it = std::find_if(connections_.begin(), connections_.end(),
                           [conn](const std::unique_ptr<Connection>& ptr) {
                             return ptr.get() == conn;
                           });
    if (it != connections_.end()) {
      to_delete_.push_back(std::move(connections_.extract(it).value()));
    }
  }

  void service() {
    if (!active_) {
      return;
    }

    if (!context_) {
      context_ = lws_create_context(&creation_info_);
      if (!context_) {
        return;
      }
    }

    {
      std::vector<std::unique_ptr<Connection>> cleanup;
      {
        std::unique_lock<std::mutex> lock(connections_mutex_);
        cleanup.swap(to_delete_);
      }
    }

    std::vector<std::unique_ptr<Connection>> pending;
    {
      std::unique_lock<std::mutex> lock(pending_mutex_);
      pending.swap(pending_connections_);
    }

    for (auto& conn : pending) {
      if (conn) {
        conn->start();
        std::unique_lock<std::mutex> lock(connections_mutex_);
        connections_.insert(std::move(conn));
      }
    }

    if (context_) {
      lws_service(context_, 0);
    }

    scheduler_->schedule([this]() { service(); }, kServiceInterval);
  }

  ~LWSClient() override {
    active_ = false;
    if (context_) {
      lws_cancel_service(context_);
      std::promise<void> p;
      auto f = p.get_future();
      scheduler_->schedule(
          [this, &p]() {
            if (context_) {
              lws_context_destroy(context_);
              context_ = nullptr;
            }
            p.set_value();
          },
          std::chrono::milliseconds(0));
      f.wait();
    }
  }

  HTTPClient* open_http(HTTPRequest request,
                        std::function<void(const HTTPResponse&)> callback,
                        std::chrono::milliseconds timeout,
                        TimeoutBehavior timeout_behavior) override {
    if (!active_) {
      return nullptr;
    }

    auto client =
        impl::make_http_client(reinterpret_cast<void**>(&context_), *this,
                               std::move(request), std::move(callback));

    auto* client_raw = static_cast<HTTPClient*>(client.get());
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
    if (!active_) {
      return nullptr;
    }

    auto client = impl::make_websocket_client(
        reinterpret_cast<void**>(&context_), *this, url, std::move(factory));

    auto* client_raw = static_cast<WebSocketClient*>(client.get());
    {
      std::unique_lock<std::mutex> lock(pending_mutex_);
      pending_connections_.push_back(std::move(client));
    }
    if (context_) {
      lws_cancel_service(context_);
    }
    return client_raw;
  }

 private:
  static int http_callback(lws* wsi, enum lws_callback_reasons reason,
                           void* user, void* in, size_t len) {
    if (wsi) {
      auto* conn = static_cast<Connection*>(lws_get_opaque_user_data(wsi));
      if (conn) {
        return impl::handle_lws_http_callback(
            conn, wsi, static_cast<int>(reason), user, in,
            static_cast<unsigned long>(len));
      }
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  static int ws_callback(lws* wsi, enum lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    if (wsi) {
      auto* conn = static_cast<Connection*>(lws_get_opaque_user_data(wsi));
      if (conn) {
        return impl::handle_lws_ws_callback(conn, wsi, static_cast<int>(reason),
                                            user, in,
                                            static_cast<unsigned long>(len));
      }
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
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
  std::vector<std::unique_ptr<Connection>> to_delete_;
};

}  // namespace

std::unique_ptr<Client> create_client(Scheduler* scheduler) {
  return std::make_unique<LWSClient>(scheduler);
}

}  // namespace synapse
