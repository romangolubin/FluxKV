#pragma once

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>

#include <cstddef>
#include <filesystem>
#include <memory>

namespace fluxkv {

class Store;

class Server {
public:
    // Keep the Store and io_context alive until server handlers finish.
    Server(asio::io_context& io, const asio::ip::tcp::endpoint& endpoint, Store& store,
           std::filesystem::path snapshot_path, std::size_t max_connections = 64);
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    unsigned short port() const;
    void start();
    void stop();

private:
    struct State;
    std::shared_ptr<State> state_;
};

} // namespace fluxkv
