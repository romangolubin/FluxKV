#include "fluxkv/store.hpp"

#include <array>
#include <fstream>
#include <limits>
#include <random>
#include <stdexcept>
#include <utility>

namespace fluxkv {
namespace {

constexpr std::array<char, 8> magic = {'F', 'L', 'U', 'X', 'K', 'V', '1', '\n'};

void write_number(std::ostream& out, std::uint64_t value)
{
    for (unsigned int shift = 0; shift < 64; shift += 8) {
        out.put(static_cast<char>((value >> shift) & 0xFF));
    }
}

bool read_number(std::istream& in, std::uint64_t& value)
{
    value = 0;
    for (unsigned int shift = 0; shift < 64; shift += 8) {
        const auto byte = in.get();
        if (byte == std::istream::traits_type::eof()) {
            return false;
        }
        value |= std::uint64_t{static_cast<unsigned char>(byte)} << shift;
    }
    return true;
}

struct SnapshotRecord {
    std::string key;
    std::string value;
    std::uint64_t deadline;
};

struct TemporarySnapshot {
    std::filesystem::path path;

    ~TemporarySnapshot()
    {
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
    }
};

} // namespace

bool Store::save(const std::filesystem::path& path, std::string& error)
{
    std::lock_guard<std::mutex> snapshot_lock(snapshot_mutex_);
    error = "could not save snapshot";
    if (path.empty()) {
        return false;
    }

    std::vector<SnapshotRecord> records;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        purge_locked(now_ms());
        records.reserve(entries_.size());
        for (const auto& entry : entries_) {
            const auto deadline = entry.second.expiry ? (*entry.second.expiry)->first : 0;
            records.push_back({entry.first, entry.second.value, static_cast<std::uint64_t>(deadline)});
        }
    }

    // Keep the temporary file on the same filesystem for atomic replacement.
    auto temporary_path = path;
    try {
        std::random_device random;
        temporary_path += "." + std::to_string(random()) + "." + std::to_string(random()) + ".tmp";
    } catch (const std::runtime_error&) {
        return false;
    }
    TemporarySnapshot temporary{std::move(temporary_path)};
    std::ofstream out(temporary.path, std::ios::binary);
    if (!out) {
        return false;
    }
    out.write(magic.data(), static_cast<std::streamsize>(magic.size()));
    write_number(out, records.size());
    for (const auto& record : records) {
        write_number(out, record.key.size());
        write_number(out, record.value.size());
        write_number(out, record.deadline);
        out.write(record.key.data(), static_cast<std::streamsize>(record.key.size()));
        out.write(record.value.data(), static_cast<std::streamsize>(record.value.size()));
    }
    out.close();
    if (!out) {
        return false;
    }

    std::error_code rename_error;
    std::filesystem::rename(temporary.path, path, rename_error);
    if (rename_error) {
        return false;
    }
    error.clear();
    return true;
}

bool Store::load(const std::filesystem::path& path, std::string& error)
{
    std::lock_guard<std::mutex> snapshot_lock(snapshot_mutex_);
    error = "could not load snapshot";
    std::ifstream in(path, std::ios::binary);
    std::array<char, magic.size()> header{};
    std::uint64_t count = 0;
    if (!in.read(header.data(), static_cast<std::streamsize>(header.size())) ||
        header != magic || !read_number(in, count) || count > max_entries_ || count > max_bytes_) {
        return false;
    }

    Store loaded(max_entries_, max_bytes_);
    for (std::uint64_t index = 0; index < count; ++index) {
        std::uint64_t key_length = 0;
        std::uint64_t value_length = 0;
        std::uint64_t deadline = 0;
        if (!read_number(in, key_length) || !read_number(in, value_length) ||
            !read_number(in, deadline) || key_length == 0 || key_length > max_key_bytes ||
            value_length > max_value_bytes ||
            key_length + value_length > max_bytes_ - loaded.bytes_ ||
            deadline > std::uint64_t{std::numeric_limits<std::int64_t>::max()}) {
            return false;
        }

        std::string key(static_cast<std::size_t>(key_length), '\0');
        std::string value(static_cast<std::size_t>(value_length), '\0');
        if (!in.read(key.data(), static_cast<std::streamsize>(key.size())) ||
            !in.read(value.data(), static_cast<std::streamsize>(value.size())) ||
            !detail::valid_key(key) || !detail::valid_value(value)) {
            return false;
        }
        const auto inserted = loaded.entries_.emplace(std::move(key), Entry{std::move(value), std::nullopt});
        if (!inserted.second) {
            return false;
        }
        if (deadline != 0) {
            inserted.first->second.expiry = loaded.expirations_.emplace(
                static_cast<std::int64_t>(deadline), inserted.first->first);
        }
        loaded.bytes_ += static_cast<std::size_t>(key_length + value_length);
    }
    if (in.peek() != std::istream::traits_type::eof() || in.bad()) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        loaded.purge_locked(now_ms());
        // Swapping both maps preserves the expiry iterators stored in their entries.
        entries_.swap(loaded.entries_);
        expirations_.swap(loaded.expirations_);
        std::swap(bytes_, loaded.bytes_);
    }
    error.clear();
    return true;
}

} // namespace fluxkv
