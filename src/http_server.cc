#include <libwebsockets.h>
#include <synapse/http_server.h>
#include <synapse/http_utils.h>

#include <algorithm>
#include <cstring>
#include <mutex>
#include <queue>
#include <unordered_map>
#include <vector>

namespace synapse {

static constexpr std::chrono::milliseconds kServiceInterval{1};

namespace {

static constexpr int kHeadersBufferSize = 8192;
static constexpr int kMaxHeaderSize = 1024;

class HTTPClientImpl : public std::enable_shared_from_this<HTTPClientImpl> {
 public:
  explicit HTTPClientImpl(lws* wsi) : wsi_(wsi) {}

  void invalidate() {
    std::lock_guard<std::mutex> lock(mutex_);
    wsi_ = nullptr;
  }

  void respond(HTTPResponse response) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!wsi_) return;
      response_ = std::move(response);
      ready_ = true;
      lws_callback_on_writable(wsi_);
    }
    lws_cancel_service(lws_get_context(wsi_));
  }

  bool is_ready() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return ready_;
  }

  HTTPResponse& get_response() { return response_; }

  enum class State {
    kWaiting,
    kHeadersSent,
    kFinished
  } state = State::kWaiting;

 private:
  lws* wsi_;
  mutable std::mutex mutex_;
  HTTPResponse response_;
  bool ready_ = false;
};

class WebSocketClientImpl : public WebSocketClient {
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

  void close() override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!wsi_) return;
      should_close_ = true;
      lws_callback_on_writable(wsi_);
    }
    lws_cancel_service(lws_get_context(wsi_));
  }

  void start() override {}

  bool write_backlog() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (should_close_) {
      return false;
    }
    if (backlog_.empty() || !wsi_) return true;

    auto message = std::move(backlog_.front());
    backlog_.pop();

    std::vector<uint8_t> buffer(LWS_PRE + message.size());
    std::memcpy(buffer.data() + LWS_PRE, message.data(), message.size());

    lws_write(wsi_, buffer.data() + LWS_PRE, message.size(), LWS_WRITE_BINARY);

    if (!backlog_.empty() && wsi_) {
      lws_callback_on_writable(wsi_);
    }
    return true;
  }

 private:
  lws* wsi_;
  std::mutex mutex_;
  bool should_close_ = false;
  std::queue<std::vector<uint8_t>> backlog_;
};

struct WSConnectionData {
  std::string url;
  std::shared_ptr<WebSocketClientImpl> client;
};

struct IncomingRequest {
  HTTPRequest request;
  bool awaiting_body = false;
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

    if (parent_data_->scheduler->scheduler_type() == SchedulerType::kLibEvent) {
      info_.options |= LWS_SERVER_OPTION_LIBEVENT;
    }
  }

  ~LWSHTTPServer() {
    for (auto& [wsi, conn] : ws_connections_) {
      conn.client->invalidate();
    }
    for (auto& [wsi, client] : http_clients_) {
      client->invalidate();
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

  static HTTPMethod get_method(lws* wsi) {
    if (lws_hdr_total_length(wsi, WSI_TOKEN_POST_URI) > 0)
      return HTTPMethod::Post;
    if (lws_hdr_total_length(wsi, WSI_TOKEN_PUT_URI) > 0)
      return HTTPMethod::Put;
    if (lws_hdr_total_length(wsi, WSI_TOKEN_DELETE_URI) > 0)
      return HTTPMethod::Delete;
    if (lws_hdr_total_length(wsi, WSI_TOKEN_PATCH_URI) > 0)
      return HTTPMethod::Patch;
    if (lws_hdr_total_length(wsi, WSI_TOKEN_OPTIONS_URI) > 0)
      return HTTPMethod::Options;
    if (lws_hdr_total_length(wsi, WSI_TOKEN_HEAD_URI) > 0)
      return HTTPMethod::Head;
    return HTTPMethod::Get;
  }

  static std::string get_uri(lws* wsi, void* in, size_t len) {
    char buf[2048];
    for (int tok : {WSI_TOKEN_GET_URI, WSI_TOKEN_POST_URI, WSI_TOKEN_PUT_URI,
                    WSI_TOKEN_DELETE_URI, WSI_TOKEN_PATCH_URI,
                    WSI_TOKEN_OPTIONS_URI, WSI_TOKEN_HEAD_URI}) {
      int hlen = lws_hdr_total_length(wsi, (lws_token_indexes)tok);
      if (hlen > 0) {
        lws_hdr_copy(wsi, buf, sizeof(buf), (lws_token_indexes)tok);
        return std::string(buf);
      }
    }
    if (in && len > 0) {
      return std::string(reinterpret_cast<char*>(in), len);
    }
    return "";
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

        IncomingRequest incoming;
        incoming.request.request_uri = get_uri(wsi, in, len);
        incoming.request.method = get_method(wsi);

        impl::parse_lws_headers(wsi, incoming.request.headers);

        auto cl_it = incoming.request.headers.find("content-length");
        bool has_body = false;
        if (cl_it != incoming.request.headers.end()) {
          try {
            if (std::stoll(cl_it->second) > 0) has_body = true;
          } catch (...) {
          }
        }

        if (!has_body) {
          auto te_it = incoming.request.headers.find("transfer-encoding");
          if (te_it != incoming.request.headers.end() &&
              te_it->second.find("chunked") != std::string::npos) {
            has_body = true;
          }
        }

        if (has_body) {
          incoming.awaiting_body = true;
          incoming.request.body = std::string("");
          self->incoming_requests_[wsi] = std::move(incoming);
          return 0;
        }

        self->process_incoming_request(wsi, std::move(incoming.request));
        return 0;
      }

      case LWS_CALLBACK_HTTP_BODY: {
        auto it = self->incoming_requests_.find(wsi);
        if (it != self->incoming_requests_.end()) {
          auto& s = std::get<std::string>(it->second.request.body);
          s.append(reinterpret_cast<const char*>(in), len);
        }
        return 0;
      }

      case LWS_CALLBACK_HTTP_BODY_COMPLETION: {
        auto it = self->incoming_requests_.find(wsi);
        if (it != self->incoming_requests_.end()) {
          HTTPRequest req = std::move(it->second.request);
          self->incoming_requests_.erase(it);
          self->process_incoming_request(wsi, std::move(req));
        }
        return 0;
      }

      case LWS_CALLBACK_HTTP_WRITEABLE:
        return self->process_outgoing_response(wsi);

      case LWS_CALLBACK_CLOSED_HTTP: {
        auto it = self->http_clients_.find(wsi);
        if (it != self->http_clients_.end()) {
          it->second->invalidate();
          self->http_clients_.erase(it);
        }
        self->incoming_requests_.erase(wsi);
        return 0;
      }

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
          if (!it->second.client->write_backlog()) {
            return -1;
          }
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
    auto client = std::make_shared<HTTPClientImpl>(wsi);
    http_clients_[wsi] = client;

    std::weak_ptr<HTTPClientImpl> weak_client = client;
    parent_data_->dispatcher(std::move(request),
                             [weak_client](HTTPResponse response) {
                               if (auto c = weak_client.lock()) {
                                 c->respond(std::move(response));
                               }
                             });
  }

  int process_outgoing_response(lws* wsi) {
    auto it = http_clients_.find(wsi);
    if (it == http_clients_.end()) return -1;

    auto& client = it->second;
    if (!client->is_ready()) return 0;

    auto& resp = client->get_response();

    if (client->state == HTTPClientImpl::State::kWaiting) {
      unsigned char buffer[kHeadersBufferSize];
      unsigned char* start = buffer + LWS_PRE;
      unsigned char* end = buffer + sizeof(buffer);
      unsigned char* p = start;

      if (lws_add_http_header_status(wsi, resp.status_code, &p, end)) {
        http_clients_.erase(it);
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
        http_clients_.erase(it);
        return 1;
      }

      for (const auto& [key, val] : resp.headers) {
        if (lws_add_http_header_by_name(
                wsi, reinterpret_cast<const unsigned char*>(key.c_str()),
                reinterpret_cast<const unsigned char*>(val.c_str()), val.size(),
                &p, end)) {
          http_clients_.erase(it);
          return 1;
        }
      }

      if (lws_finalize_http_header(wsi, &p, end)) {
        http_clients_.erase(it);
        return 1;
      }

      if (lws_write(wsi, start, p - start, LWS_WRITE_HTTP_HEADERS) < 0) {
        http_clients_.erase(it);
        return -1;
      }

      if (content_length > 0) {
        client->state = HTTPClientImpl::State::kHeadersSent;
        lws_callback_on_writable(wsi);
        return 0;
      }
      http_clients_.erase(it);
      return 0;
    }

    if (client->state == HTTPClientImpl::State::kHeadersSent) {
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
        http_clients_.erase(it);
        return -1;
      }
      http_clients_.erase(it);
      return lws_http_transaction_completed(wsi) ? 0 : -1;
    }

    return 0;
  }

 private:
  HTTPServerData* parent_data_;
  lws_context_creation_info info_;
  lws_context* context_ = nullptr;
  lws_protocols protocols_[3];
  std::unordered_map<lws*, std::shared_ptr<HTTPClientImpl>> http_clients_;
  std::unordered_map<lws*, WSConnectionData> ws_connections_;
  std::unordered_map<lws*, IncomingRequest> incoming_requests_;
};

class HTTPServerImpl : public HTTPServer {
 public:
  HTTPServerImpl(Scheduler* scheduler, int port)
      : data_(std::make_shared<HTTPServerData>()) {
    data_->port = port;
    data_->scheduler = scheduler;

    std::weak_ptr<HTTPServerData> weak_data = data_;
    data_->dispatcher = [weak_data](HTTPRequest req, HTTPResponder respond) {
      if (auto data = weak_data.lock()) {
        std::lock_guard<std::mutex> lock(data->mutex);
        auto it = data->handlers.find(req.request_uri);
        if (it != data->handlers.end()) {
          it->second(std::move(req), std::move(respond));
          return;
        }
        if (data->fallback_handler) {
          data->fallback_handler(std::move(req), std::move(respond));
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
      return
          [sync_h = std::get<HTTPSyncHandler>(std::move(handler))](
              HTTPRequest req, HTTPResponder respond) { respond(sync_h(req)); };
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
