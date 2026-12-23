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

class LWSHTTPClient : public HTTPClient {
 public:
  LWSHTTPClient(lws_context** context_ptr,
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

  ~LWSHTTPClient() override {}

  int process_http_event(lws* wsi, lws_callback_reasons reason, void* user,
                         void* in, size_t len) {
    if (wsi != wsi_) {
      return 0;
    }

    if (!active_) {
      return remove_and_close();
    }

    switch (reason) {
      case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        if (retry_count_ < 3 && context_ptr_ && *context_ptr_) {
          retry_count_++;
          wsi_ = lws_client_connect_via_info(&connect_info_);
          if (wsi_) {
            return 0;
          }
        }
        if (!completed_) {
          completed_ = true;
          callback_(resp_);
        }
        active_ = false;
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
          callback_(resp_);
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
    if (wsi_) {
      lws_set_opaque_user_data(wsi_, nullptr);
      wsi_ = nullptr;
    }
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
  int retry_count_ = 0;

  lws_client_connect_info connect_info_;
  lws* wsi_ = nullptr;

  HTTPRequestStatus status_;
};

}  // namespace

namespace impl {

std::unique_ptr<Connection> make_http_client(
    void** context_ptr, ConnectionManager& connection_manager,
    HTTPRequest request, std::function<void(const HTTPResponse&)> callback) {
  return std::unique_ptr<Connection>(new LWSHTTPClient(
      reinterpret_cast<lws_context**>(context_ptr), connection_manager,
      std::move(request), std::move(callback)));
}

int handle_lws_http_callback(Connection* conn, void* wsi, int reason,
                             void* user, void* in, unsigned long len) {
  if (auto* client = dynamic_cast<LWSHTTPClient*>(conn)) {
    return client->process_http_event(static_cast<lws*>(wsi),
                                      static_cast<lws_callback_reasons>(reason),
                                      user, in, static_cast<size_t>(len));
  }
  return 0;
}

}  // namespace impl

}  // namespace synapse
