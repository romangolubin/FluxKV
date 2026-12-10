#include <fluxkv/server.hpp>
#include <fluxkv/store.hpp>

#include <asio.hpp>

#include <array>
#include <cstddef>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace {

using asio::ip::tcp;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

tcp::endpoint loopback(unsigned short port) {
    return {asio::ip::address_v4::loopback(), port};
}

class TestServer {
public:
    explicit TestServer(std::size_t max_connections)
        : server_(io_, loopback(0), store_, {}, max_connections) {
        server_.start();
        try {
            for (auto& worker : workers_) {
                worker = std::thread([this] { io_.run(); });
            }
        } catch (...) {
            stop();
            throw;
        }
    }

    ~TestServer() { stop(); }

    unsigned short port() const { return server_.port(); }

    void stop() {
        server_.stop();
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

private:
    asio::io_context io_;
    fluxkv::Store store_;
    fluxkv::Server server_;
    std::array<std::thread, 2> workers_;
};

class Client {
public:
    explicit Client(unsigned short port) : socket_(io_) { socket_.connect(loopback(port)); }

    void send(std::string_view bytes) { asio::write(socket_, asio::buffer(bytes.data(), bytes.size())); }

    std::string read_line() {
        const auto count = asio::read_until(socket_, asio::dynamic_buffer(pending_, 8192), '\n');
        const auto line = pending_.substr(0, count);
        pending_.erase(0, count);
        return line;
    }

    bool disconnected() {
        std::array<char, 1> data{};
        asio::error_code error;
        const auto bytes = socket_.read_some(asio::buffer(data), error);
        return pending_.empty() && bytes == 0 &&
               (error == asio::error::eof || error == asio::error::connection_reset);
    }

private:
    asio::io_context io_;
    tcp::socket socket_;
    std::string pending_;
};

void framing_and_shared_store() {
    TestServer server(4);
    require(server.port() != 0, "server did not bind an ephemeral port");
    Client first(server.port());
    Client second(server.port());
    first.send("PING\r\nSET shared first");
    require(first.read_line() == "PONG\n", "CRLF request did not work");
    second.send("GET shared\n");
    require(second.read_line() == "NIL\n", "incomplete request modified the store");
    first.send(" second\nGET shared\nPING\n");
    require(first.read_line() == "OK\n" && first.read_line() == "VALUE first second\n" &&
                first.read_line() == "PONG\n",
            "partial and merged requests were not framed in order");
    second.send("GET shared\nDEL shared\n");
    require(second.read_line() == "VALUE first second\n" && second.read_line() == "INT 1\n",
            "clients did not share the store");
    first.send("GET shared\n");
    require(first.read_line() == "NIL\n", "delete was not visible to the other client");
}

void connection_and_request_limits() {
    TestServer server(2);
    Client first(server.port());
    Client second(server.port());
    first.send("PING\n");
    second.send("PING\n");
    require(first.read_line() == "PONG\n" && second.read_line() == "PONG\n",
            "server did not accept clients up to its limit");
    Client excess(server.port());
    require(excess.disconnected(), "server accepted a client above its connection limit");

    const std::string exact = "SET " + std::string(91, 'k') + " " + std::string(4000, 'v');
    first.send(exact + "\r\n");
    require(first.read_line() == "OK\n", "server rejected a 4096-byte request with CRLF");
    first.send(std::string(4097, 'x') + '\n');
    require(first.read_line() == "ERR request too long\n" && first.disconnected(),
            "server did not close an oversized request");
    second.send("PING\n");
    require(second.read_line() == "PONG\n", "rejecting one client affected another");

    server.stop();
    require(second.disconnected(), "stopping server left an active connection open");
}

} // namespace

int main() {
    try {
        framing_and_shared_store();
        connection_and_request_limits();
        std::cout << "2 FluxKV TCP test cases passed\n";
    } catch (const std::exception& failure) {
        std::cerr << failure.what() << '\n';
        return 1;
    }
}
