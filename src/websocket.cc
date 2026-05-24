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

class WebSocketClient {
 public:
  virtual ~WebSocketClient() = default;
  virtual void send(std::vector<uint8_t> data) = 0;
};

class LWSWebSocketClient
    : public WebSocketClient,
      public std::enable_shared_from_this<LWSWebSocketClient> {
 public:
  LWSWebSocketClient(Scheduler* scheduler, const std::string& url,
                     WebSocketConnectionFactory factory)
      : scheduler_(scheduler), factory_(std::move(factory)), url_(url) {
    std::memset(&creation_info_, 0, sizeof(creation_info_));
    std::memset(&connect_info_, 0, sizeof(connect_info_));
    std::memset(protocols_, 0, sizeof(protocols_));

    protocols_[0] = {"ws", LWSWebSocketClient::callback, 0, 0, 0, this, 0};
    protocols_[1] = LWS_PROTOCOL_LIST_TERM;

    creation_info_.port = CONTEXT_PORT_NO_LISTEN;
    creation_info_.protocols = protocols_;
    creation_info_.gid = -1;
    creation_info_.uid = -1;
    creation_info_.user = this;
    creation_info_.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;

    context_ = lws_create_context(&creation_info_);
    if (!context_) return;

    const char *protocol_dummy, *path_temp;
    std::string uri_copy = url_;
    if (lws_parse_uri(uri_copy.data(), &protocol_dummy, &connect_info_.address,
                      &connect_info_.port, &path_temp)) {
      return;
    }

    bool is_ssl = (std::strcmp(protocol_dummy, "wss") == 0);
    path_ = "/" + std::string(path_temp);

    connect_info_.context = context_;
    connect_info_.path = path_.c_str();
    connect_info_.ssl_connection = is_ssl ? LCCSCF_USE_SSL : 0;
    connect_info_.host = connect_info_.address;
    connect_info_.origin = connect_info_.address;
    connect_info_.ietf_version_or_minus_one = -1;
    connect_info_.protocol = protocols_[0].name;
    connect_info_.pwsi = &wsi_;

    lws_client_connect_via_info(&connect_info_);
    active_ = (wsi_ != nullptr);
  }

  void send(std::vector<uint8_t> data) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!wsi_) return;
      backlog_.emplace(std::move(data));
      lws_callback_on_writable(wsi_);
    }
    if (context_) {
      lws_cancel_service(context_);
    }
  }

  void service() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!active_) return;
    }
    if (context_) {
      lws_service(context_, 0);
    }

    auto self = shared_from_this();
    scheduler_->schedule([self]() {
      self->service();
    }, kServiceInterval);
  }

  void invalidate() {
    std::lock_guard<std::mutex> lock(mutex_);
    wsi_ = nullptr;
    active_ = false;
  }

  ~LWSWebSocketClient() override {
    if (context_) {
      lws_context_destroy(context_);
    }
  }

 private:
  static int callback(lws* wsi, enum lws_callback_reasons reason, void* user,
                      void* in, size_t len) {
    auto* context = lws_get_context(wsi);
    auto* self = reinterpret_cast<LWSWebSocketClient*>(lws_context_user(context));
    if (!self) return lws_callback_http_dummy(wsi, reason, user, in, len);

    switch (reason) {
      case LWS_CALLBACK_CLIENT_ESTABLISHED:
        self->handler_ = self->factory_(WebSocketConnection(self->shared_from_this()));
        return 0;

      case LWS_CALLBACK_CLIENT_RECEIVE: {
        if (!self->handler_) return 0;
        std::vector<uint8_t> data(reinterpret_cast<uint8_t*>(in),
                                  reinterpret_cast<uint8_t*>(in) + len);
        self->handler_->on_data(std::move(data));
        return 0;
      }

      case LWS_CALLBACK_CLIENT_WRITEABLE: {
        std::lock_guard<std::mutex> lock(self->mutex_);
        if (self->backlog_.empty() || !self->wsi_) return 0;

        auto message = std::move(self->backlog_.front());
        self->backlog_.pop();

        std::vector<uint8_t> buffer(LWS_PRE + message.size());
        std::memcpy(buffer.data() + LWS_PRE, message.data(), message.size());

        lws_write(self->wsi_, buffer.data() + LWS_PRE, message.size(),
                  LWS_WRITE_BINARY);

        if (!self->backlog_.empty()) {
          lws_callback_on_writable(self->wsi_);
        }
        return 0;
      }

      case LWS_CALLBACK_CLIENT_CLOSED:
      case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        self->handler_.reset();
        self->invalidate();
        return 0;

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  Scheduler* scheduler_;
  WebSocketConnectionFactory factory_;
  std::unique_ptr<WebSocketConnectionHandler> handler_;
  std::string url_;
  std::string path_;
  lws_context_creation_info creation_info_;
  lws_client_connect_info connect_info_;
  lws_context* context_ = nullptr;
  lws* wsi_ = nullptr;
  lws_protocols protocols_[2];
  bool active_ = false;
  std::mutex mutex_;
  std::queue<std::vector<uint8_t>> backlog_;
};

}  // namespace impl

WebSocketConnection::WebSocketConnection(
    std::weak_ptr<impl::WebSocketClient> impl)
    : impl_(std::move(impl)) {}

void WebSocketConnection::send(std::vector<uint8_t> data) const {
  if (auto s = impl_.lock()) {
    s->send(std::move(data));
  }
}

WebSocketController::WebSocketController(WebSocketConnectionFactory factory)
    : factory_(std::move(factory)) {}

void WebSocketController::on_connect(WebSocketConnection conn) {
  handlers_[conn] = factory_(conn);
}

void WebSocketController::on_disconnect(WebSocketConnection conn) {
  handlers_.erase(conn);
}

void WebSocketController::on_data(WebSocketConnection conn,
                                  std::vector<uint8_t> data) {
  auto it = handlers_.find(conn);
  if (it != handlers_.end()) {
    it->second->on_data(std::move(data));
  }
}

WebSocketConnection open_websocket(
    Scheduler* scheduler, const std::string& url,
    WebSocketConnectionFactory factory) {
  auto client = std::make_shared<impl::LWSWebSocketClient>(
      scheduler, url, std::move(factory));
  client->service();
  return WebSocketConnection(client);
}

}  // namespace synapse
