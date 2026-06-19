#ifndef SYNAPSE_IMPL_HTTP_UTILS_H_
#define SYNAPSE_IMPL_HTTP_UTILS_H_

#include <libwebsockets.h>

#include <algorithm>
#include <cctype>
#include <string>
#include <unordered_map>

namespace synapse {
namespace impl {

inline void parse_lws_headers(
    lws* wsi, std::unordered_map<std::string, std::string>& headers) {
  for (int n = 0;; n++) {
    const unsigned char* token_name = lws_token_to_string((lws_token_indexes)n);
    if (!token_name) {
      break;
    }

    int hlen = lws_hdr_total_length(wsi, (lws_token_indexes)n);
    if (hlen <= 0) {
      continue;
    }

    std::string name(reinterpret_cast<const char*>(token_name));

    while (!name.empty() &&
           std::isspace(static_cast<unsigned char>(name.back())))
      name.pop_back();
    if (!name.empty() && name.back() == ':') name.pop_back();
    while (!name.empty() &&
           std::isspace(static_cast<unsigned char>(name.back())))
      name.pop_back();
    std::transform(name.begin(), name.end(), name.begin(),
                   [](unsigned char c) { return std::tolower(c); });

    std::string value;
    value.resize(hlen);
    lws_hdr_copy(wsi, value.data(), hlen + 1, (lws_token_indexes)n);
    headers[std::move(name)] = std::move(value);
  }
}

}  // namespace impl
}  // namespace synapse

#endif  // SYNAPSE_IMPL_HTTP_UTILS_H_
