#include <fluxkv/server.hpp>
#include <fluxkv/store.hpp>

#include <asio/ip/address_v4.hpp>
#include <asio/signal_set.hpp>

#include <charconv>
#include <csignal>
#include <exception>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace {

constexpr unsigned short default_port = 7379;

unsigned short parse_port(std::string_view value)
{
    unsigned short port = 0;
    const auto* end = value.data() + value.size();
    const auto parsed = std::from_chars(value.data(), end, port);
    if (parsed.ec != std::errc{} || parsed.ptr != end) {
        throw std::invalid_argument("port must be an integer from 0 to 65535");
    }
    return port;
}

} // namespace

int main(int argc, char** argv)
{
    if (argc > 3) {
        std::cerr << "Usage: fluxkv_server [port [snapshot-path]]\n";
        return 2;
    }

    try {
        const auto port = argc >= 2 ? parse_port(argv[1]) : default_port;
        const std::filesystem::path snapshot_path = argc >= 3 ? argv[2] : "fluxkv.snapshot";
        if (snapshot_path.empty()) {
            throw std::invalid_argument("snapshot path must be nonempty");
        }

        fluxkv::Store store;
        std::string load_error;
        if (std::filesystem::exists(snapshot_path) && !store.load(snapshot_path, load_error)) {
            std::cerr << "Could not load snapshot: " << load_error << '\n';
            return 1;
        }

        asio::io_context io;
        const asio::ip::tcp::endpoint endpoint(asio::ip::address_v4::loopback(), port);
        fluxkv::Server server(io, endpoint, store, snapshot_path);
        asio::signal_set signals(io, SIGINT, SIGTERM);
        signals.async_wait([&server](const asio::error_code& error, int) {
            if (!error) {
                server.stop();
            }
        });

        server.start();
        std::cout << "FluxKV listening on 127.0.0.1:" << server.port() << std::endl;

        std::exception_ptr background_error;
        std::thread worker([&] {
            try {
                io.run();
            } catch (...) {
                background_error = std::current_exception();
                io.stop();
            }
        });
        try {
            io.run();
        } catch (...) {
            io.stop();
            worker.join();
            throw;
        }
        worker.join();
        if (background_error) {
            std::rethrow_exception(background_error);
        }
    } catch (const std::exception& error) {
        std::cerr << "FluxKV: " << error.what() << '\n';
        return 1;
    }
}
