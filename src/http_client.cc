#include <libwebsockets.h>
#include <synapse/http_client.h>
#include <synapse/http_utils.h>

#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace synapse {

namespace {
static constexpr std::chrono::milliseconds kServiceInterval{1};

class LWSHTTPClientv2 : public HTTPClient {
 public:
  LWSHTTPClientv2(lws_context** context_ptr,
                  ConnectionManager& connection_manager, HTTPRequest&& req,
                  std::function<void(const HTTPResponse&)>&& callback)
      : context_ptr_(context_ptr),
        req_(std::move(req)),
        callback_(std::move(callback)),
        connection_manager_(connection_manager) {
    resp_.status_code = 0;
    std::memset(&connect_info_, 0, sizeof(connect_info_));

    const char *protocol_dummy, *path_temp;
    if (lws_parse_uri(req_.request_uri.data(), &protocol_dummy,
                      &connect_info_.address, &connect_info_.port,
                      &path_temp)) {
      return;
    }

    std::string protocol(protocol_dummy);
    if (protocol.find("https") != std::string::npos) {
      connect_info_.ssl_connection = LCCSCF_USE_SSL;
    } else {
      connect_info_.ssl_connection = 0;
    }

    address_ = std::string(connect_info_.address);
    path_ = "/" + std::string(path_temp);
    connect_info_.address = address_.c_str();
    connect_info_.path = path_.c_str();
    connect_info_.host = address_.c_str();
    connect_info_.origin = address_.c_str();
    connect_info_.ietf_version_or_minus_one = -1;
    connect_info_.protocol = "http";
    connect_info_.local_protocol_name = nullptr;
    connect_info_.pwsi = &wsi_;
    connect_info_.alpn = "http/1.1";
    connect_info_.opaque_user_data = this;

    switch (req_.method) {
      case HTTPMethod::Post:
        connect_info_.method = "POST";
        break;
      case HTTPMethod::Put:
        connect_info_.method = "PUT";
        break;
      case HTTPMethod::Delete:
        connect_info_.method = "DELETE";
        break;
      case HTTPMethod::Patch:
        connect_info_.method = "PATCH";
        break;
      case HTTPMethod::Options:
        connect_info_.method = "OPTIONS";
        break;
      case HTTPMethod::Head:
        connect_info_.method = "HEAD";
        break;
      default:
        connect_info_.method = "GET";
        break;
    }
  }

  void start() override {
    if (context_ptr_ && *context_ptr_) {
      connect_info_.context = *context_ptr_;
    }
    resp_.body = std::string("");
    active_ = true;
    wsi_ = lws_client_connect_via_info(&connect_info_);
    if (!wsi_) {
      active_ = false;
      status_ = HTTPRequestStatus::kConnectionError;
      callback_(resp_);
      connection_manager_.remove(this);
      return;
    }
  }

  void close() override {
    active_ = false;
    if (wsi_) {
      lws_callback_on_writable(wsi_);
    }
  }

  HTTPRequestStatus status() override { return status_; }

  ~LWSHTTPClientv2() override {}

  int process_http_event(lws* wsi, lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    if (!active_) {
      return remove_and_close();
    }
    switch (reason) {
      case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        active_ = false;
        callback_(resp_);
        return remove_and_close();

      case LWS_CALLBACK_CLIENT_APPEND_HANDSHAKE_HEADER: {
        unsigned char** p = reinterpret_cast<unsigned char**>(in);
        unsigned char* end = (*p) + len - 1;

        size_t body_size = 0;
        if (std::holds_alternative<std::string>(req_.body)) {
          body_size = std::get<std::string>(req_.body).size();
        } else {
          body_size =
              std::get<std::pair<const char*, size_t>>(req_.body).second;
        }

        if (body_size > 0) {
          lws_client_http_body_pending(wsi, 1);
          if (req_.headers.find("content-length") == req_.headers.end()) {
            std::string slen = std::to_string(body_size);
            if (lws_add_http_header_by_token(
                    wsi, WSI_TOKEN_HTTP_CONTENT_LENGTH,
                    reinterpret_cast<const unsigned char*>(slen.c_str()),
                    slen.size(), p, end)) {
              active_ = false;
              return remove_and_close();
            }
          }
        }

        for (const auto& [key, value] : req_.headers) {
          if (lws_add_http_header_by_name(
                  wsi, reinterpret_cast<const unsigned char*>(key.c_str()),
                  reinterpret_cast<const unsigned char*>(value.data()),
                  value.size(), p, end)) {
            active_ = false;
            return remove_and_close();
          }
        }
        break;
      }

      case LWS_CALLBACK_ESTABLISHED_CLIENT_HTTP:
        resp_.status_code = lws_http_client_http_response(wsi);
        impl::parse_lws_headers(wsi, resp_.headers);
        break;

      case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
      case LWS_CALLBACK_COMPLETED_CLIENT_HTTP:
        if (!completed_) {
          completed_ = true;
          if (resp_.status_code > 0) {
            callback_(resp_);
          }
        }
        active_ = false;
        return remove_and_close();

      case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE: {
        const char* data = nullptr;
        size_t size = 0;
        if (std::holds_alternative<std::string>(req_.body)) {
          const auto& s = std::get<std::string>(req_.body);
          data = s.data();
          size = s.size();
        } else {
          auto pair = std::get<std::pair<const char*, std::size_t>>(req_.body);
          data = pair.first;
          size = pair.second;
        }
        if (size > 0) {
          if (lws_write(
                  wsi,
                  reinterpret_cast<unsigned char*>(const_cast<char*>(data)),
                  size, LWS_WRITE_HTTP_FINAL) < 0) {
            active_ = false;
            return remove_and_close();
          }
          lws_client_http_body_pending(wsi, 0);
        }
        return 0;
      }

      case LWS_CALLBACK_RECEIVE_CLIENT_HTTP: {
        char buf[2048 + LWS_PRE];
        char* p = &buf[LWS_PRE];
        int n = sizeof(buf) - LWS_PRE;
        if (lws_http_client_read(wsi, &p, &n) < 0) {
          active_ = false;
          return remove_and_close();
        }
        return 0;
      }

      case LWS_CALLBACK_RECEIVE_CLIENT_HTTP_READ:
        if (std::holds_alternative<std::string>(resp_.body)) {
          std::get<std::string>(resp_.body)
              .append(reinterpret_cast<const char*>(in), len);
        }
        return 0;

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  int remove_and_close() {
    active_ = false;
    connection_manager_.remove(this);
    return -1;
  }

  lws_context** context_ptr_ = nullptr;
  HTTPRequest req_;
  HTTPResponse resp_;
  std::function<void(const HTTPResponse&)> callback_;
  ConnectionManager& connection_manager_;
  std::string address_;
  std::string path_;

  bool active_ = false;
  bool completed_ = false;

  lws_client_connect_info connect_info_;
  lws* wsi_ = nullptr;

  HTTPRequestStatus status_;
};

class LWSHTTPClient : public std::enable_shared_from_this<LWSHTTPClient> {
 public:
  LWSHTTPClient(Scheduler* scheduler, HTTPRequest&& req,
                std::function<void(const HTTPResponse&)>&& callback)
      : scheduler_(scheduler),
        req_(std::move(req)),
        callback_(std::move(callback)) {
    std::memset(&creation_info_, 0, sizeof(creation_info_));
    std::memset(&connect_info_, 0, sizeof(connect_info_));
    std::memset(protocols_, 0, sizeof(protocols_));

    protocols_[0] = {"http", LWSHTTPClient::callback, 0, 0, 0, this, 0};
    protocols_[1] = LWS_PROTOCOL_LIST_TERM;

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

    const char *protocol_dummy, *path_temp;
    if (lws_parse_uri(req_.request_uri.data(), &protocol_dummy,
                      &connect_info_.address, &connect_info_.port,
                      &path_temp)) {
      return;
    }

    std::string protocol(protocol_dummy);
    if (protocol.find("https") != std::string::npos) {
      connect_info_.ssl_connection = LCCSCF_USE_SSL;
    } else {
      connect_info_.ssl_connection = 0;
    }

    path_ = "/" + std::string(path_temp);
    connect_info_.path = path_.c_str();
    connect_info_.context = context_;
    connect_info_.host = connect_info_.address;
    connect_info_.origin = connect_info_.address;
    connect_info_.ietf_version_or_minus_one = -1;
    connect_info_.protocol = protocols_[0].name;
    connect_info_.pwsi = &wsi_;
    connect_info_.alpn = "http/1.1";

    switch (req_.method) {
      case HTTPMethod::Post:
        connect_info_.method = "POST";
        break;
      case HTTPMethod::Put:
        connect_info_.method = "PUT";
        break;
      case HTTPMethod::Delete:
        connect_info_.method = "DELETE";
        break;
      case HTTPMethod::Patch:
        connect_info_.method = "PATCH";
        break;
      case HTTPMethod::Options:
        connect_info_.method = "OPTIONS";
        break;
      case HTTPMethod::Head:
        connect_info_.method = "HEAD";
        break;
      default:
        connect_info_.method = "GET";
        break;
    }

    lws_client_connect_via_info(&connect_info_);
    if (!wsi_) {
      return;
    }

    resp_.body = std::string("");
    active_ = true;
  }

  void service() {
    if (!active_) {
      return;
    }
    if (context_) {
      lws_service(context_, 0);
    }
    auto self = shared_from_this();
    scheduler_->schedule([self]() { self->service(); }, kServiceInterval);
  }

  ~LWSHTTPClient() {
    if (context_) {
      lws_context_destroy(context_);
    }
  }

 private:
  static int callback(lws* wsi, enum lws_callback_reasons reason, void* user,
                      void* in, size_t len) {
    auto* protocol = lws_get_protocol(wsi);
    if (!protocol) return lws_callback_http_dummy(wsi, reason, user, in, len);

    auto* self = reinterpret_cast<LWSHTTPClient*>(protocol->user);
    if (!self) return lws_callback_http_dummy(wsi, reason, user, in, len);

    return self->process_http_event(wsi, reason, user, in, len);
  }

  int process_http_event(lws* wsi, lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    switch (reason) {
      case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        active_ = false;
        callback_(resp_);
        return -1;

      case LWS_CALLBACK_CLIENT_APPEND_HANDSHAKE_HEADER: {
        unsigned char** p = reinterpret_cast<unsigned char**>(in);
        unsigned char* end = (*p) + len - 1;

        size_t body_size = 0;
        if (std::holds_alternative<std::string>(req_.body)) {
          body_size = std::get<std::string>(req_.body).size();
        } else {
          body_size =
              std::get<std::pair<const char*, size_t>>(req_.body).second;
        }

        if (body_size > 0) {
          lws_client_http_body_pending(wsi, 1);
          if (req_.headers.find("content-length") == req_.headers.end()) {
            std::string slen = std::to_string(body_size);
            if (lws_add_http_header_by_token(
                    wsi, WSI_TOKEN_HTTP_CONTENT_LENGTH,
                    reinterpret_cast<const unsigned char*>(slen.c_str()),
                    slen.size(), p, end)) {
              active_ = false;
              return -1;
            }
          }
        }

        for (const auto& [key, value] : req_.headers) {
          if (lws_add_http_header_by_name(
                  wsi, reinterpret_cast<const unsigned char*>(key.c_str()),
                  reinterpret_cast<const unsigned char*>(value.data()),
                  value.size(), p, end)) {
            active_ = false;
            return -1;
          }
        }
        break;
      }

      case LWS_CALLBACK_ESTABLISHED_CLIENT_HTTP:
        resp_.status_code = lws_http_client_http_response(wsi);
        impl::parse_lws_headers(wsi, resp_.headers);
        break;

      case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
        active_ = false;
        break;

      case LWS_CALLBACK_COMPLETED_CLIENT_HTTP:
        callback_(resp_);
        active_ = false;
        break;

      case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE: {
        const char* data = nullptr;
        size_t size = 0;
        if (std::holds_alternative<std::string>(req_.body)) {
          const auto& s = std::get<std::string>(req_.body);
          data = s.data();
          size = s.size();
        } else {
          auto pair = std::get<std::pair<const char*, std::size_t>>(req_.body);
          data = pair.first;
          size = pair.second;
        }
        if (size > 0) {
          if (lws_write(
                  wsi,
                  reinterpret_cast<unsigned char*>(const_cast<char*>(data)),
                  size, LWS_WRITE_HTTP_FINAL) < 0) {
            active_ = false;
            return -1;
          }
          lws_client_http_body_pending(wsi, 0);
        }
        return 0;
      }

      case LWS_CALLBACK_RECEIVE_CLIENT_HTTP: {
        char buf[2048 + LWS_PRE];
        char* p = &buf[LWS_PRE];
        int n = sizeof(buf) - LWS_PRE;
        if (lws_http_client_read(wsi, &p, &n) < 0) return -1;
        return 0;
      }

      case LWS_CALLBACK_RECEIVE_CLIENT_HTTP_READ:
        if (std::holds_alternative<std::string>(resp_.body)) {
          std::get<std::string>(resp_.body)
              .append(reinterpret_cast<const char*>(in), len);
        }
        return 0;

      default:
        break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
  }

  Scheduler* scheduler_;
  HTTPRequest req_;
  HTTPResponse resp_;
  std::function<void(const HTTPResponse&)> callback_;
  bool active_ = false;
  bool completed_ = false;
  std::string path_;

  lws_context_creation_info creation_info_;
  lws_client_connect_info connect_info_;
  lws_context* context_ = nullptr;
  lws* wsi_ = nullptr;
  lws_protocols protocols_[2];
};

}  // namespace

namespace impl {

std::unique_ptr<Connection> make_http_client(
    void** context_ptr, ConnectionManager& connection_manager,
    HTTPRequest request, std::function<void(const HTTPResponse&)> callback) {
  return std::unique_ptr<Connection>(new LWSHTTPClientv2(
      reinterpret_cast<lws_context**>(context_ptr), connection_manager,
      std::move(request), std::move(callback)));
}

int handle_lws_http_callback(Connection* conn, void* wsi, int reason,
                             void* user, void* in, unsigned long len) {
  if (auto* client = dynamic_cast<LWSHTTPClientv2*>(conn)) {
    return client->process_http_event(static_cast<lws*>(wsi),
                                      static_cast<lws_callback_reasons>(reason),
                                      user, in, static_cast<size_t>(len));
  }
  return 0;
}

}  // namespace impl

void open_http(Scheduler* scheduler, HTTPRequest request,
               std::function<void(const HTTPResponse&)> callback) {
  auto client = std::make_shared<LWSHTTPClient>(scheduler, std::move(request),
                                                std::move(callback));
  client->service();
}

}  // namespace synapse
