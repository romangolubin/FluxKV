#pragma once

#include <asio.hpp>

#include <array>
#include <charconv>
#include <stdexcept>
#include <string>
#include <string_view>

namespace fluxkv {

inline unsigned number(std::string_view text, unsigned min, unsigned max, const char* message)
{
    unsigned value = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() ||
        value < min || value > max) {
        throw std::invalid_argument(message);
    }
    return value;
}

class WireClient {
public:
    explicit WireClient(unsigned short port) : socket_(io_)
    {
        socket_.connect({asio::ip::address_v4::loopback(), port});
        socket_.set_option(asio::ip::tcp::no_delay(true));
    }

    std::string exchange(const std::string& command)
    {
        if (command.find_first_of("\r\n") != std::string::npos) {
            throw std::invalid_argument("A command must fit on one line");
        }
        static constexpr char newline = '\n';
        const std::array<asio::const_buffer, 2> request{
            asio::buffer(command), asio::buffer(&newline, 1)
        };
        asio::write(socket_, request);
        const auto size = asio::read_until(socket_, asio::dynamic_buffer(reply_, 20 * 1024), '\n');
        std::string line = reply_.substr(0, size - 1);
        reply_.erase(0, size);
        return line;
    }

private:
    asio::io_context io_;
    asio::ip::tcp::socket socket_;
    std::string reply_;
};

} // namespace fluxkv
