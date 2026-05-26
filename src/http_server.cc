#include <libwebsockets.h>
#include <synapse/http_server.h>

#include <algorithm>
#include <cstring>
#include <mutex>
#include <queue>
#include <unordered_map>
#include <vector>

namespace synapse {

static constexpr std::chrono::milliseconds kServiceInterval{1};

namespace impl {
class WebSocketClient {
 public:
  virtual ~WebSocketClient() = default;
  virtual void send(std::vector<uint8_t> data) = 0;
};
}  // namespace impl

namespace {

static constexpr int kHeadersBufferSize = 8192;
static constexpr int kMaxHeaderSize = 1024;

struct HTTPConnectionData {
  enum class State { kProcessedRequest, kHeadersSent, kFinished } state;
  HTTPResponse response;
};

class WebSocketClientImpl : public impl::WebSocketClient {
 public:
  explicit WebSocketClientImpl(lws* wsi) : wsi_(wsi) {}

  void invalidate() {
    std::lock_guard<std::mutex> lock(mutex_);
    wsi_ = nullptr;
  }

  void send(std::vector<uint8_t> data) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!wsi_) return;
      backlog_.emplace(std::move(data));
      lws_callback_on_writable(wsi_);
    }
    lws_cancel_service(lws_get_context(wsi_));
  }

  void write_backlog() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (backlog_.empty() || !wsi_) return;

    auto message = std::move(backlog_.front());
    backlog_.pop();

    std::vector<uint8_t> buffer(LWS_PRE + message.size());
    std::memcpy(buffer.data() + LWS_PRE, message.data(), message.size());

    if (lws_write(wsi_, buffer.data() + LWS_PRE, message.size(),
                  LWS_WRITE_BINARY) < static_cast<int>(message.size())) {
      // TODO: Error handling.
    }

    if (!backlog_.empty() && wsi_) {
      lws_callback_on_writable(wsi_);
    }
  }

 private:
  lws* wsi_;
  std::mutex mutex_;
  std::queue<std::vector<uint8_t>> backlog_;
};

struct WSConnectionData {
  std::string url;
  std::shared_ptr<WebSocketClientImpl> client;
};

struct HTTPServerData {
  int port;
  Scheduler* scheduler;
  std::mutex mutex;
  std::unordered_map<std::string, HTTPAsyncHandler> handlers;
  std::unordered_map<std::string, std::unique_ptr<RawWebSocketController>>
      ws_handlers;
  HTTPAsyncHandler fallback_handler;
  HTTPAsyncHandler dispatcher;
  std::unique_ptr<class LWSHTTPServer> server;
  bool running = false;
};

class LWSHTTPServer {
 public:
  explicit LWSHTTPServer(HTTPServerData* parent_data)
      : parent_data_(parent_data) {
    std::memset(protocols_, 0, sizeof(protocols_));
    protocols_[0] = {"http", LWSHTTPServer::callback_http, 0, 0, 0, this, 0};
    protocols_[1] = {"ws", LWSHTTPServer::callback_ws, 0, 0, 0, this, 0};
    protocols_[2] = LWS_PROTOCOL_LIST_TERM;

    std::memset(&info_, 0, sizeof(info_));
    info_.port = parent_data_->port;
    info_.protocols = protocols_;
    info_.user = this;
    info_.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;
  }

  ~LWSHTTPServer() {
    for (auto& [wsi, conn] : ws_connections_) {
      conn.client->invalidate();
    }
    stop();
  }

  bool start() {
    context_ = lws_create_context(&info_);
    return context_ != nullptr;
  }

  void stop() {
    if (context_) {
      lws_context_destroy(context_);
      context_ = nullptr;
    }
  }

  void cancel() {
    if (context_) {
      lws_cancel_service(context_);
    }
  }

  void service() {
    if (context_) {
      lws_service(context_, 0);
    }
  }

  static int callback_http(lws* wsi, enum lws_callback_reasons reason,
                           void* user, void* in, size_t len) {
    auto* protocol = lws_get_protocol(wsi);
    if (!protocol) {
      return lws_callback_http_dummy(wsi, reason, user, in, len);
    }

    auto* self = reinterpret_cast<LWSHTTPServer*>(protocol->user);
    if (!self) {
      return lws_callback_http_dummy(wsi, reason, user, in, len);
    }

    switch (reason) {
      case LWS_CALLBACK_HTTP: {
        // If it's a WebSocket upgrade request, don't handle it here.
        if (lws_hdr_total_length(wsi, WSI_TOKEN_UPGRADE)) {
          return lws_callback_http_dummy(wsi, reason, user, in, len);
        }

        HTTPRequest request;
        request.request_uri = reinterpret_cast<char*>(in);
        request.method = HTTPMethod::Get;

        for (int n = 0;; n++) {
          const unsigned char* token_name =
              lws_token_to_string((lws_token_indexes)n);
          if (!token_name) break;
          int hlen = lws_hdr_total_length(wsi, (lws_token_indexes)n);
          if (hlen > 0) {
            std::string name(reinterpret_cast<const char*>(token_name));
            while (!name.empty() &&
                   (std::isspace(name.back()) || name.back() == ':')) {
              name.pop_back();
            }
            std::transform(name.begin(), name.end(), name.begin(), ::tolower);

            std::string value;
            value.resize(hlen + 1);
            lws_hdr_copy(wsi, value.data(), hlen + 1, (lws_token_indexes)n);
            request.headers[std::move(name)] = std::move(value);
          }
        }

        self->process_incoming_request(wsi, std::move(request));
        return 0;
      }

      case LWS_CALLBACK_HTTP_WRITEABLE:
        return self->process_outgoing_response(wsi);

      case LWS_CALLBACK_CLOSED_HTTP:
        self->http_connections_.erase(wsi);
        return 0;

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  static int callback_ws(lws* wsi, enum lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    auto* protocol = lws_get_protocol(wsi);
    if (!protocol) return lws_callback_http_dummy(wsi, reason, user, in, len);

    auto* self = reinterpret_cast<LWSHTTPServer*>(protocol->user);
    if (!self) return lws_callback_http_dummy(wsi, reason, user, in, len);

    switch (reason) {
      case LWS_CALLBACK_ESTABLISHED: {
        char buffer[1024];
        int hlen = lws_hdr_total_length(wsi, WSI_TOKEN_GET_URI);
        if (hlen <= 0 || hlen >= static_cast<int>(sizeof(buffer))) {
          return -1;
        }

        lws_hdr_copy(wsi, buffer, sizeof(buffer), WSI_TOKEN_GET_URI);
        std::string url(buffer);

        RawWebSocketController* controller = nullptr;
        {
          std::lock_guard<std::mutex> lock(self->parent_data_->mutex);
          auto it = self->parent_data_->ws_handlers.find(url);
          if (it == self->parent_data_->ws_handlers.end()) {
            return -1;
          }
          controller = it->second.get();
        }

        auto client_impl = std::make_shared<WebSocketClientImpl>(wsi);
        self->ws_connections_[wsi] = {url, client_impl};
        controller->on_connect(WebSocketConnection(client_impl));
        return 0;
      }

      case LWS_CALLBACK_RECEIVE: {
        auto it = self->ws_connections_.find(wsi);
        if (it == self->ws_connections_.end()) {
          return -1;
        }

        RawWebSocketController* controller = nullptr;
        {
          std::lock_guard<std::mutex> lock(self->parent_data_->mutex);
          auto handler_it =
              self->parent_data_->ws_handlers.find(it->second.url);
          if (handler_it == self->parent_data_->ws_handlers.end()) return -1;
          controller = handler_it->second.get();
        }

        std::vector<uint8_t> data(reinterpret_cast<uint8_t*>(in),
                                  reinterpret_cast<uint8_t*>(in) + len);
        controller->on_data(WebSocketConnection(it->second.client),
                            std::move(data));
        return 0;
      }

      case LWS_CALLBACK_SERVER_WRITEABLE: {
        auto it = self->ws_connections_.find(wsi);
        if (it != self->ws_connections_.end()) {
          it->second.client->write_backlog();
        }
        return 0;
      }

      case LWS_CALLBACK_CLOSED: {
        auto it = self->ws_connections_.find(wsi);
        if (it == self->ws_connections_.end()) return 0;

        RawWebSocketController* controller = nullptr;
        {
          std::lock_guard<std::mutex> lock(self->parent_data_->mutex);
          auto handler_it =
              self->parent_data_->ws_handlers.find(it->second.url);
          if (handler_it != self->parent_data_->ws_handlers.end()) {
            controller = handler_it->second.get();
          }
        }

        if (controller) {
          controller->on_disconnect(WebSocketConnection(it->second.client));
        }

        it->second.client->invalidate();
        self->ws_connections_.erase(it);
        return 0;
      }

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  void process_incoming_request(lws* wsi, HTTPRequest&& request) {
    parent_data_->dispatcher(request, [this, wsi](HTTPResponse response) {
      http_connections_[wsi] = {HTTPConnectionData::State::kProcessedRequest,
                                std::move(response)};
      lws_callback_on_writable(wsi);
    });
  }

  int process_outgoing_response(lws* wsi) {
    auto it = http_connections_.find(wsi);
    if (it == http_connections_.end()) return -1;

    auto& conn = it->second;
    auto& resp = conn.response;

    if (conn.state == HTTPConnectionData::State::kProcessedRequest) {
      unsigned char buffer[kHeadersBufferSize];
      unsigned char* start = buffer + LWS_PRE;
      unsigned char* end = buffer + sizeof(buffer);
      unsigned char* p = start;

      if (lws_add_http_header_status(wsi, resp.status_code, &p, end)) {
        http_connections_.erase(it);
        return 1;
      }

      size_t content_length = 0;
      if (std::holds_alternative<std::string>(resp.body)) {
        content_length = std::get<std::string>(resp.body).size();
      } else {
        content_length =
            std::get<std::pair<const char*, std::size_t>>(resp.body).second;
      }

      if (lws_add_http_header_content_length(wsi, content_length, &p, end)) {
        http_connections_.erase(it);
        return 1;
      }

      for (const auto& [key, val] : resp.headers) {
        if (lws_add_http_header_by_name(
                wsi, reinterpret_cast<const unsigned char*>(key.c_str()),
                reinterpret_cast<const unsigned char*>(val.c_str()), val.size(),
                &p, end)) {
          http_connections_.erase(it);
          return 1;
        }
      }

      if (lws_finalize_http_header(wsi, &p, end)) {
        http_connections_.erase(it);
        return 1;
      }

      if (lws_write(wsi, start, p - start, LWS_WRITE_HTTP_HEADERS) < 0) {
        http_connections_.erase(it);
        return -1;
      }

      if (content_length > 0) {
        conn.state = HTTPConnectionData::State::kHeadersSent;
        lws_callback_on_writable(wsi);
        return 0;
      }
      http_connections_.erase(it);
      return -1;
    }

    if (conn.state == HTTPConnectionData::State::kHeadersSent) {
      const char* data = nullptr;
      size_t size = 0;
      std::string body_str;

      if (std::holds_alternative<std::string>(resp.body)) {
        body_str = std::get<std::string>(resp.body);
        data = body_str.data();
        size = body_str.size();
      } else {
        auto pair = std::get<std::pair<const char*, std::size_t>>(resp.body);
        data = pair.first;
        size = pair.second;
      }

      std::vector<unsigned char> buffer(LWS_PRE + size);
      std::memcpy(buffer.data() + LWS_PRE, data, size);

      if (lws_write(wsi, buffer.data() + LWS_PRE, size, LWS_WRITE_HTTP_FINAL) <
          0) {
        http_connections_.erase(it);
        return -1;
      }
      http_connections_.erase(it);
      return lws_http_transaction_completed(wsi) ? 0 : -1;
    }

    return 0;
  }

 private:
  HTTPServerData* parent_data_;
  lws_context_creation_info info_;
  lws_context* context_ = nullptr;
  lws_protocols protocols_[3];
  std::unordered_map<lws*, HTTPConnectionData> http_connections_;
  std::unordered_map<lws*, WSConnectionData> ws_connections_;
};

class HTTPServerImpl : public HTTPServer {
 public:
  HTTPServerImpl(Scheduler* scheduler, int port)
      : data_(std::make_shared<HTTPServerData>()) {
    data_->port = port;
    data_->scheduler = scheduler;

    std::weak_ptr<HTTPServerData> weak_data = data_;
    data_->dispatcher = [weak_data](const HTTPRequest& req,
                                    HTTPResponder respond) {
      if (auto data = weak_data.lock()) {
        std::lock_guard<std::mutex> lock(data->mutex);
        auto it = data->handlers.find(req.request_uri);
        if (it != data->handlers.end()) {
          it->second(req, std::move(respond));
          return;
        }
        if (data->fallback_handler) {
          data->fallback_handler(req, std::move(respond));
          return;
        }
      }
      respond(HTTPResponse{404, {}, "Not Found"});
    };
    data_->server = std::make_unique<LWSHTTPServer>(data_.get());
  }

  ~HTTPServerImpl() override {
    if (data_) {
      {
        std::lock_guard<std::mutex> lock(data_->mutex);
        data_->running = false;
      }
      if (data_->server) {
        data_->server->cancel();
      }
    }
  }

  void register_handler(const std::string& url, HTTPHandler handler) override {
    std::lock_guard<std::mutex> lock(data_->mutex);
    data_->handlers[url] = adapt(std::move(handler));
  }

  void register_fallback_handler(HTTPHandler handler) override {
    std::lock_guard<std::mutex> lock(data_->mutex);
    data_->fallback_handler = adapt(std::move(handler));
  }

  void register_handler(
      const std::string& url,
      std::unique_ptr<RawWebSocketController> controller) override {
    std::lock_guard<std::mutex> lock(data_->mutex);
    data_->ws_handlers[url] = std::move(controller);
  }

  bool start() {
    if (data_->server->start()) {
      data_->running = true;
      struct Loop {
        std::weak_ptr<HTTPServerData> weak_data;
        void operator()() {
          if (auto data = weak_data.lock()) {
            {
              std::lock_guard<std::mutex> lock(data->mutex);
              if (!data->running) return;
            }
            data->server->service();
            data->scheduler->schedule(*this, kServiceInterval);
          }
        }
      };
      data_->scheduler->schedule(Loop{data_}, kServiceInterval);
      return true;
    }
    return false;
  }

 private:
  static HTTPAsyncHandler adapt(HTTPHandler handler) {
    if (std::holds_alternative<HTTPSyncHandler>(handler)) {
      return [sync_h = std::get<HTTPSyncHandler>(std::move(handler))](
                 const HTTPRequest& req, HTTPResponder respond) {
        respond(sync_h(req));
      };
    } else if (std::holds_alternative<std::unique_ptr<HTTPController>>(
                   handler)) {
      std::shared_ptr<HTTPController> controller =
          std::get<std::unique_ptr<HTTPController>>(std::move(handler));
      return [controller = std::move(controller)](HTTPRequest req,
                                                  HTTPResponder respond) {
        controller->on_request(std::move(req), std::move(respond));
      };
    }
    return std::get<HTTPAsyncHandler>(std::move(handler));
  }

  std::shared_ptr<HTTPServerData> data_;
};

}  // namespace

std::unique_ptr<HTTPServer> create_http_server(Scheduler* scheduler, int port) {
  auto server = std::make_unique<HTTPServerImpl>(scheduler, port);
  if (server->start()) {
    return server;
  }
  return nullptr;
}

}  // namespace synapse
