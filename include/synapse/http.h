#ifndef SYNAPSE_HTTP_H_
#define SYNAPSE_HTTP_H_

#include <string>
#include <unordered_map>
#include <utility>
#include <variant>

namespace synapse {

enum class HTTPMethod {
  Get,
  Post,
  Put,
  Delete,
  Patch,
  Options,
  Head,
};

using HTTPBody = std::variant<std::string, std::pair<const char*, std::size_t>>;

struct HTTPRequest {
  HTTPMethod method;
  std::string request_uri;
  std::unordered_map<std::string, std::string> query_params;
  std::unordered_map<std::string, std::string> headers;
  HTTPBody body;
};

struct HTTPResponse {
  int status_code;
  std::unordered_map<std::string, std::string> headers;
  HTTPBody body;
};

}  // namespace synapse

#endif  // SYNAPSE_HTTP_H_
