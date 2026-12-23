#include <libwebsockets.h>
#include <synapse/scheduler.h>
#include <synapse/websocket.h>

#include <cstring>
#include <mutex>
#include <queue>
#include <string>

namespace synapse {
namespace impl {

static constexpr std::chrono::milliseconds kServiceInterval{1};

class LWSWebSocketClient : public WebSocketClient {
 public:
  LWSWebSocketClient(void** context_ptr, ConnectionManager& connection_manager,
                     const std::string& url, WebSocketConnectionFactory factory)
      : context_ptr_(context_ptr),
        connection_manager_(connection_manager),
        url_(url),
        factory_(std::move(factory)),
        shared_this_(this, [](WebSocketClient*) {}) {
    std::memset(&connect_info_, 0, sizeof(connect_info_));
  }

  void start() override {
    if (!context_ptr_ || !*context_ptr_) return;
    auto* context = *reinterpret_cast<lws_context**>(context_ptr_);

    const char *protocol_dummy, *path_temp;
    if (lws_parse_uri(url_.data(), &protocol_dummy, &connect_info_.address,
                      &connect_info_.port, &path_temp)) {
      connection_manager_.remove(this);
      return;
    }

    bool is_ssl = (std::strcmp(protocol_dummy, "wss") == 0);
    address_ = connect_info_.address;
    path_ = "/" + std::string(path_temp);

    connect_info_.context = context;
    connect_info_.address = address_.c_str();
    connect_info_.path = path_.c_str();
    connect_info_.ssl_connection = is_ssl ? LCCSCF_USE_SSL : 0;
    connect_info_.host = connect_info_.address;
    connect_info_.origin = connect_info_.address;
    connect_info_.ietf_version_or_minus_one = -1;
    connect_info_.protocol = "ws";
    connect_info_.pwsi = &wsi_;
    connect_info_.opaque_user_data = static_cast<Connection*>(this);

    active_ = true;
    wsi_ = lws_client_connect_via_info(&connect_info_);
    if (!wsi_) {
      active_ = false;
      connection_manager_.remove(this);
    }
  }

  void send(std::vector<uint8_t> data) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      backlog_.emplace(std::move(data));
      if (wsi_) {
        lws_callback_on_writable(wsi_);
      }
    }
    if (context_ptr_ && *context_ptr_) {
      lws_cancel_service(*reinterpret_cast<lws_context**>(context_ptr_));
    }
  }

  void close() override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      should_close_ = true;
      if (wsi_) {
        lws_callback_on_writable(wsi_);
      }
    }
    if (context_ptr_ && *context_ptr_) {
      lws_cancel_service(*reinterpret_cast<lws_context**>(context_ptr_));
    }
  }

  int process_ws_event(lws* wsi, lws_callback_reasons reason, void* user,
                       void* in, size_t len) {
    if (wsi != wsi_) {
      return 0;
    }

    if (!active_) {
      return remove_and_close();
    }

    switch (reason) {
      case LWS_CALLBACK_EVENT_WAIT_CANCELLED: {
        std::lock_guard<std::mutex> lock(mutex_);
        if (wsi_) {
          lws_callback_on_writable(wsi_);
        }
        return 0;
      }

      case LWS_CALLBACK_CLIENT_ESTABLISHED: {
        handler_ = factory_(WebSocketConnection(shared_this_));
        std::lock_guard<std::mutex> lock(mutex_);
        if (!backlog_.empty() && wsi_) {
          lws_callback_on_writable(wsi_);
        }
        return 0;
      }

      case LWS_CALLBACK_CLIENT_RECEIVE: {
        if (!handler_) return 0;
        std::vector<uint8_t> data(reinterpret_cast<uint8_t*>(in),
                                  reinterpret_cast<uint8_t*>(in) + len);
        handler_->on_data(std::move(data));
        return 0;
      }

      case LWS_CALLBACK_CLIENT_WRITEABLE: {
        {
          std::lock_guard<std::mutex> lock(mutex_);
          if (should_close_) {
            lws_close_reason(wsi, LWS_CLOSE_STATUS_NORMAL, nullptr, 0);
            return -1;
          }
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (backlog_.empty() || !wsi_) return 0;

        auto message = std::move(backlog_.front());
        backlog_.pop();

        std::vector<uint8_t> buffer(LWS_PRE + message.size());
        std::memcpy(buffer.data() + LWS_PRE, message.data(), message.size());

        lws_write(wsi_, buffer.data() + LWS_PRE, message.size(),
                  LWS_WRITE_BINARY);

        if (!backlog_.empty()) {
          lws_callback_on_writable(wsi_);
        }
        return 0;
      }

      case LWS_CALLBACK_CLIENT_CLOSED:
      case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        handler_.reset();
        return remove_and_close();

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  ~LWSWebSocketClient() override {}

 private:
  int remove_and_close() {
    active_ = false;
    if (wsi_) {
      lws_set_opaque_user_data(wsi_, nullptr);
      wsi_ = nullptr;
    }
    connection_manager_.remove(this);
    return -1;
  }

  void** context_ptr_ = nullptr;
  ConnectionManager& connection_manager_;
  std::string url_;
  std::string address_;
  std::string path_;
  WebSocketConnectionFactory factory_;
  std::unique_ptr<WebSocketConnectionHandler> handler_;

  lws_client_connect_info connect_info_;
  lws* wsi_ = nullptr;
  bool active_ = false;
  bool should_close_ = false;
  std::mutex mutex_;
  std::queue<std::vector<uint8_t>> backlog_;

  std::shared_ptr<WebSocketClient> shared_this_;
};

std::unique_ptr<Connection> make_websocket_client(
    void** context_ptr, ConnectionManager& connection_manager,
    const std::string& url, WebSocketConnectionFactory factory) {
  return std::unique_ptr<Connection>(new LWSWebSocketClient(
      context_ptr, connection_manager, url, std::move(factory)));
}

int handle_lws_ws_callback(Connection* conn, void* wsi, int reason, void* user,
                           void* in, unsigned long len) {
  if (auto* client = dynamic_cast<LWSWebSocketClient*>(conn)) {
    return client->process_ws_event(static_cast<lws*>(wsi),
                                    static_cast<lws_callback_reasons>(reason),
                                    user, in, static_cast<size_t>(len));
  }
  return 0;
}

}  // namespace impl

}  // namespace synapse
