#include "fluxkv/store.hpp"

#include <algorithm>
#include <utility>

namespace fluxkv {

bool detail::valid_key(std::string_view key)
{
    return !key.empty() && key.size() <= max_key_bytes &&
           std::all_of(key.begin(), key.end(), [](unsigned char ch) {
               return ch >= 33 && ch <= 126;
           });
}

bool detail::valid_value(std::string_view value)
{
    return value.size() <= max_value_bytes &&
           std::all_of(value.begin(), value.end(), [](unsigned char ch) {
               return ch >= 32 && ch <= 126;
           });
}

Store::Store(std::size_t max_entries, std::size_t max_bytes)
    : max_entries_(max_entries), max_bytes_(max_bytes)
{
}

std::int64_t Store::now_ms()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

bool Store::set(std::string key, std::string value)
{
    if (!detail::valid_key(key) || !detail::valid_value(value)) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    const auto found = entries_.find(key);
    if (found != entries_.end()) {
        const auto remaining = bytes_ - found->second.value.size();
        if (value.size() > max_bytes_ - remaining) {
            return false;
        }
        found->second.value = std::move(value);
        bytes_ = remaining + found->second.value.size();
        clear_expiry(found->second);
        return true;
    }

    const auto added = key.size() + value.size();
    if (entries_.size() == max_entries_ || added > max_bytes_ - bytes_) {
        return false;
    }
    entries_.emplace(std::move(key), Entry{std::move(value), std::nullopt});
    bytes_ += added;
    return true;
}

std::optional<std::string> Store::get(std::string_view key)
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    const auto found = entries_.find(key);
    if (found == entries_.end()) {
        return std::nullopt;
    }
    return found->second.value;
}

bool Store::erase(std::string_view key)
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    const auto found = entries_.find(key);
    if (found == entries_.end()) {
        return false;
    }
    erase_locked(found);
    return true;
}

bool Store::exists(std::string_view key)
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    return entries_.find(key) != entries_.end();
}

bool Store::expire(std::string_view key, std::chrono::seconds ttl)
{
    if (ttl.count() < 0 || ttl.count() > detail::max_ttl_seconds) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto now = now_ms();
    purge_locked(now);
    const auto found = entries_.find(key);
    if (found == entries_.end()) {
        return false;
    }
    if (ttl.count() == 0) {
        erase_locked(found);
        return true;
    }

    const auto deadline = now + std::chrono::duration_cast<std::chrono::milliseconds>(ttl).count();
    const auto expiry = expirations_.emplace(deadline, found->first);
    clear_expiry(found->second);
    found->second.expiry = expiry;
    return true;
}

std::int64_t Store::ttl(std::string_view key)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto now = now_ms();
    purge_locked(now);
    const auto found = entries_.find(key);
    if (found == entries_.end()) {
        return -2;
    }
    if (!found->second.expiry) {
        return -1;
    }
    const auto remaining = (*found->second.expiry)->first - now;
    return remaining / 1000 + (remaining % 1000 != 0);
}

std::vector<std::string> Store::keys()
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    std::vector<std::string> result;
    result.reserve(entries_.size());
    for (const auto& entry : entries_) {
        result.push_back(entry.first);
    }
    return result;
}

void Store::purge_expired()
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
}

Store::Stats Store::stats()
{
    std::lock_guard<std::mutex> lock(mutex_);
    purge_locked(now_ms());
    return {entries_.size(), bytes_};
}

void Store::purge_locked(std::int64_t now)
{
    while (!expirations_.empty() && expirations_.begin()->first <= now) {
        erase_locked(entries_.find(expirations_.begin()->second));
    }
}

void Store::clear_expiry(Entry& entry)
{
    if (entry.expiry) {
        expirations_.erase(*entry.expiry);
        entry.expiry.reset();
    }
}

void Store::erase_locked(Entries::iterator entry)
{
    bytes_ -= entry->first.size() + entry->second.value.size();
    clear_expiry(entry->second);
    entries_.erase(entry);
}

} // namespace fluxkv
