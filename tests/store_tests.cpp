#include <fluxkv/protocol.hpp>
#include <fluxkv/store.hpp>

#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using fluxkv::execute;
using fluxkv::Store;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void mutations_and_limits() {
    Store store(2, 8);
    require(!store.get("missing") && !store.exists("missing") && !store.erase("missing"),
            "missing key looked present");
    require(store.set("a", "one") && store.set("b", "two"), "initial writes failed");
    require(store.stats().entries == 2 && store.stats().bytes == 8, "wrong accounting after writes");
    require(!store.set("c", "") && !store.set("a", "longer") && store.get("a") == "one",
            "capacity failure mutated the store");
    require(store.set("a", "") && store.get("a") == "" && store.exists("a"),
            "empty value was lost");
    require(store.erase("b") && store.set("c", "two") && store.keys() == std::vector<std::string>{"a", "c"},
            "delete did not free the entry or keys were not sorted");
    require(store.stats().entries == 2 && store.stats().bytes == 5, "wrong accounting after updates");
}

void expiration() {
    Store store(3);
    require(store.ttl("missing") == -2 && !store.expire("missing", 0s), "wrong missing TTL");
    require(store.set("short", "value") && store.ttl("short") == -1, "wrong persistent TTL");
    require(store.expire("short", 1s) && store.ttl("short") == 1, "positive TTL was not rounded up");
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (store.exists("short") && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    store.purge_expired();
    require(!store.get("short") && store.ttl("short") == -2 && store.stats().entries == 0 &&
                store.stats().bytes == 0,
            "expired entry was retained");
    require(store.set("instant", "value") && store.expire("instant", 0s) && !store.exists("instant"),
            "zero TTL did not delete immediately");
    require(store.set("reset", "first") && store.expire("reset", 30s) && store.set("reset", "second") &&
                store.ttl("reset") == -1,
            "SET left the previous expiration in place");
}

void concurrent_access() {
    Store store(128);
    std::vector<std::future<bool>> writers;
    std::promise<void> start;
    const auto gate = start.get_future().share();
    for (int worker = 0; worker < 4; ++worker) {
        writers.push_back(std::async(std::launch::async, [&store, worker, gate] {
            gate.wait();
            for (int item = 0; item < 32; ++item) {
                const auto key = std::to_string(worker * 32 + item);
                if (!store.set(key, key) || store.get(key) != key) {
                    return false;
                }
            }
            return true;
        }));
    }
    start.set_value();
    for (auto& result : writers) {
        require(result.get(), "concurrent write or read failed");
    }
    require(store.stats().entries == 128 && store.keys().size() == 128,
            "concurrent access changed the entry count");
}

struct SnapshotFixture {
    SnapshotFixture() {
        const auto seed = std::chrono::steady_clock::now().time_since_epoch().count();
        for (int attempt = 0; attempt < 100; ++attempt) {
            directory = fs::current_path() / ("fluxkv-test-" + std::to_string(seed) + "-" + std::to_string(attempt));
            if (fs::create_directory(directory)) {
                return;
            }
        }
        throw std::runtime_error("could not create test directory");
    }

    ~SnapshotFixture() {
        std::error_code error;
        fs::remove_all(directory, error);
    }

    fs::path directory;
};

void persistence() {
    const SnapshotFixture fixture;
    const auto snapshot = fixture.directory / "store.bin";
    Store source;
    require(source.set("persistent", "alpha") && source.set("expiring", "beta") &&
                source.expire("expiring", 30s),
            "snapshot setup failed");
    std::string error;
    require(execute(source, "SAVE", snapshot) == "OK\n", "could not save snapshot");
    Store restored;
    require(restored.set("stale", "remove") && restored.load(snapshot, error), "could not load snapshot");
    const auto remaining = restored.ttl("expiring");
    require(restored.get("persistent") == "alpha" && restored.ttl("persistent") == -1 &&
                restored.get("expiring") == "beta" && remaining > 0 && remaining <= 30 &&
                !restored.exists("stale"),
            "snapshot lost values or TTL, or merged with the old store");

    fs::resize_file(snapshot, fs::file_size(snapshot) - 1);
    require(!restored.load(snapshot, error) && !error.empty(), "truncated snapshot was accepted");
    require(restored.stats().entries == 2 && restored.get("persistent") == "alpha" &&
                restored.get("expiring") == "beta",
            "failed load changed the current store");
}

void protocol() {
    Store store;
    const auto command = [&store](const std::string& line) { return execute(store, line, {}); };
    require(command("pInG") == "PONG\n" && command("SET key words with  spaces") == "OK\n" &&
                command("GET key") == "VALUE words with  spaces\n" && command("EXISTS key") == "INT 1\n" &&
                command("TTL key") == "INT -1\n",
            "basic command response differed");
    require(command("SET empty ") == "OK\n" && command("GET empty") == "VALUE \n" &&
                command("KEYS") == "KEYS empty key\n" && command("INFO") == "INFO keys=2 bytes=26\n",
            "empty values, ordering or INFO response differed");
    require(command("EXPIRE key 0") == "INT 1\n" && command("GET key") == "NIL\n" &&
                command("DEL empty") == "INT 1\n" && command("DEL empty") == "INT 0\n" &&
                command("TTL empty") == "INT -2\n",
            "delete or expire response differed");
    for (const auto& invalid : std::vector<std::string>{"", "PING extra", "SET key", "SET  key v", "GET key extra",
                                                       "GET\tkey", "EXPIRE key -1", "EXPIRE key x", "unknown",
                                                       "SET key \t", "GET " + std::string(129, 'x'),
                                                       "SET key " + std::string(4001, 'x'), std::string(4097, 'x')}) {
        require(command(invalid).rfind("ERR", 0) == 0, "malformed command did not return ERR");
    }
    require(command("INFO") == "INFO keys=0 bytes=0\n", "malformed command mutated the store");

    std::string expected = "KEYS";
    for (int i = 0; i < 129; ++i) {
        const auto key = std::to_string(1000 + i);
        require(store.set(key, ""), "could not populate KEYS test");
        if (i < 128) {
            expected += " " + key;
        }
    }
    require(command("KEYS") == expected + "\n", "KEYS output was not sorted or capped at 128");
}

} // namespace

int main() {
    try {
        mutations_and_limits();
        expiration();
        concurrent_access();
        persistence();
        protocol();
        std::cout << "5 FluxKV store/protocol test cases passed\n";
    } catch (const std::exception& failure) {
        std::cerr << failure.what() << '\n';
        return 1;
    }
}
