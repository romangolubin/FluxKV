#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace fluxkv {

inline constexpr std::size_t max_request_bytes = 4096;
inline constexpr std::size_t max_key_bytes = 128;
inline constexpr std::size_t max_value_bytes = 4000;
inline constexpr std::size_t max_keys_response = 128;

namespace detail {
bool valid_key(std::string_view key);
bool valid_value(std::string_view value);
inline constexpr std::int64_t max_ttl_seconds = 31536000;
}

class Store {
public:
    explicit Store(std::size_t max_entries = 10000, std::size_t max_bytes = 16 * 1024 * 1024);

    bool set(std::string key, std::string value);
    std::optional<std::string> get(std::string_view key);
    bool erase(std::string_view key);
    bool exists(std::string_view key);
    bool expire(std::string_view key, std::chrono::seconds ttl);
    std::int64_t ttl(std::string_view key);
    std::vector<std::string> keys();
    void purge_expired();

    struct Stats {
        std::size_t entries;
        std::size_t bytes;
    };
    Stats stats();

    bool save(const std::filesystem::path& path, std::string& error);
    bool load(const std::filesystem::path& path, std::string& error);

private:
    using Expirations = std::multimap<std::int64_t, std::string>;
    struct Entry {
        std::string value;
        std::optional<Expirations::iterator> expiry;
    };
    using Entries = std::map<std::string, Entry, std::less<>>;

    static std::int64_t now_ms();
    void purge_locked(std::int64_t now);
    void clear_expiry(Entry& entry);
    void erase_locked(Entries::iterator entry);

    const std::size_t max_entries_;
    const std::size_t max_bytes_;
    std::size_t bytes_ = 0;
    Expirations expirations_;
    Entries entries_;
    std::mutex mutex_;
    std::mutex snapshot_mutex_;
};

} // namespace fluxkv
