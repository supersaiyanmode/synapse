# Synapse: A Modern C++17 Library for Asynchronous HTTP and WebSocket Services

Synapse is a high-performance C++17 library for building robust and asynchronous HTTP and WebSocket servers and clients. It provides a clean, modern API for network communication, featuring a flexible middleware pipeline for WebSocket connections and a handler-based approach for HTTP services.

## Features

*   **Asynchronous HTTP Server:** Create HTTP servers with customizable request handlers.
*   **Asynchronous HTTP Client:** Perform HTTP requests with a callback interface.
*   **WebSocket Server & Client:** WebSocket implementation for real-time communication.
*   **Middleware Pipeline:** Object-oriented system for composing data processing logic for WebSockets (e.g., logging, authentication, serialization).
*   **Built on `libwebsockets`:** Utilizes `libwebsockets` for WebSocket transport.
*   **Modern C++17:** Developed with modern C++ practices for performance and maintainability.
*   **Event Loop**: Comes out of the box with an event loop that runs on a separate thread, but can easily accept any other event loop.

## Building the Project

Synapse uses CMake as its build system. It automatically fetches and builds external dependencies (`libwebsockets` for WebSockets and `googletest` for testing).

### Prerequisites

*   A C++17 compatible compiler (e.g., GCC, Clang, MSVC)
*   CMake (version 3.15 or higher)

### Steps

1.  **Clone the repository:**
    ```bash
    git clone https://github.com/your-repo/synapse.git
    cd synapse
    ```
2.  **Create a build directory and configure CMake:**
    ```bash
    mkdir build
    cd build
    cmake ..
    ```
3.  **Build the project:**
    ```bash
    cmake --build .
    ```

This will build the `synapse` library.

## Running Tests and Examples

By default, this will build the `synapse` library. To build examples, use the CMake option `-DSYNAPSE_BUILD_EXAMPLES=ON` when configuring. Similarly, `SYNAPSE_BUILD_TESTS=ON` to run tests.

```bash
cmake -DSYNAPSE_BUILD_EXAMPLES=ON -DSYNAPSE_BUILD_TESTS=ON ..
cmake --build .
./tests/synapse_tests
```


## Usage Examples

### HTTP Server

A simple HTTP server & client demonstrating request handling can be found in:
[`examples/http_basic_example.cc`](examples/http_basic_example.cc)

### WebSocket Pipelines

A complete example demonstrating WebSocket client and server middleware pipelines can be found in:
[`examples/websocket_pipeline_example.cc`](examples/websocket_pipeline_example.cc)

#### Server WebSocket Pipeline Registration:
Use `make_per_connection_websocket_server_pipeline` to bind a factory creating stateful per-connection pipeline handlers:
```cpp
server->register_handler(
    "/ws_endpoint",
    make_per_connection_websocket_server_pipeline([](auto responder) {
      return std::make_unique<ServerPipeline>(std::move(responder));
    }));
```

#### Client WebSocket Pipeline Connection:
Use `make_websocket_client_pipeline` to establish client-side pipeline connections:
```cpp
auto client_factory = make_websocket_client_pipeline([](auto responder) {
  return std::make_unique<ClientPipeline>(std::move(responder));
});
open_websocket(&scheduler, "ws://127.0.0.1:40789/ws_endpoint", std::move(client_factory));
```

_Note: For more detailed working examples and advanced usage, please refer to the `tests/` directory._

## Dependencies

*   [libwebsockets](https://libwebsockets.org/): Used for WebSocket communication. Automatically fetched by CMake.
*   [googletest](https://github.com/google/googletest): Used for unit and integration testing. Automatically fetched by CMake.

## Contributing

Open issues or submit pull requests.

