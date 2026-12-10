#include "fluxkv/protocol.hpp"

#include <algorithm>
#include <charconv>
#include <system_error>

namespace fluxkv {
namespace {

std::string integer_response(std::int64_t value)
{
    return "INT " + std::to_string(value) + '\n';
}

} // namespace

std::string execute(Store& store, std::string_view line, const std::filesystem::path& snapshot_path)
{
    if (line.size() > max_request_bytes) {
        return "ERR request too long\n";
    }
    if (line.empty() || line.front() == ' ' ||
        !std::all_of(line.begin(), line.end(), [](unsigned char ch) {
            return ch >= 32 && ch <= 126;
        })) {
        return "ERR syntax\n";
    }

    const auto separator = line.find(' ');
    std::string command(line.substr(0, separator));
    for (auto& ch : command) {
        if (ch >= 'a' && ch <= 'z') {
            ch = static_cast<char>(ch - 'a' + 'A');
        }
    }

    const bool has_args = separator != std::string_view::npos;
    if (command == "PING" || command == "KEYS" || command == "INFO" || command == "SAVE") {
        if (has_args) {
            return "ERR syntax\n";
        }
        if (command == "PING") {
            return "PONG\n";
        }
        if (command == "KEYS") {
            const auto keys = store.keys();
            std::string response = "KEYS";
            for (std::size_t index = 0; index < std::min(keys.size(), max_keys_response); ++index) {
                response += ' ';
                response += keys[index];
            }
            response += '\n';
            return response;
        }
        if (command == "INFO") {
            const auto stats = store.stats();
            return "INFO keys=" + std::to_string(stats.entries) +
                   " bytes=" + std::to_string(stats.bytes) + '\n';
        }
        std::string error;
        return store.save(snapshot_path, error) ? "OK\n" : "ERR snapshot\n";
    }

    const auto arguments = has_args ? line.substr(separator + 1) : std::string_view{};
    if (command == "SET" || command == "EXPIRE") {
        const auto key_end = arguments.find(' ');
        const auto key = arguments.substr(0, key_end);
        if (key_end == std::string_view::npos || !detail::valid_key(key)) {
            return "ERR syntax\n";
        }
        const auto value = arguments.substr(key_end + 1);
        if (command == "SET") {
            if (!detail::valid_value(value)) {
                return "ERR syntax\n";
            }
            return store.set(std::string(key), std::string(value)) ? "OK\n" : "ERR capacity\n";
        }

        std::uint64_t seconds = 0;
        const auto end = value.data() + value.size();
        const auto parsed = std::from_chars(value.data(), end, seconds);
        if (parsed.ec != std::errc{} || parsed.ptr != end ||
            seconds > static_cast<std::uint64_t>(detail::max_ttl_seconds)) {
            return "ERR syntax\n";
        }
        return integer_response(store.expire(key, std::chrono::seconds(seconds)));
    }

    if (command == "GET" || command == "DEL" || command == "EXISTS" || command == "TTL") {
        if (!detail::valid_key(arguments)) {
            return "ERR syntax\n";
        }
        if (command == "GET") {
            const auto value = store.get(arguments);
            return value ? "VALUE " + *value + '\n' : "NIL\n";
        }
        if (command == "DEL") {
            return integer_response(store.erase(arguments));
        }
        if (command == "EXISTS") {
            return integer_response(store.exists(arguments));
        }
        return integer_response(store.ttl(arguments));
    }

    return "ERR unknown command\n";
}

} // namespace fluxkv
