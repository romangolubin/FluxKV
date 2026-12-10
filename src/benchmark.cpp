#include "wire_client.hpp"

#include <algorithm>
#include <chrono>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

std::vector<double> run(fluxkv::WireClient& client, const std::string& key, unsigned count)
{
    std::string set = "SET " + key + " " + std::string(32, 'x');
    std::string get = "GET " + key;
    const auto value = "VALUE " + std::string(32, 'x');
    std::vector<double> samples;
    samples.reserve(count);
    for (unsigned i = 0; i < count; ++i) {
        const bool reading = i % 2 != 0;
        const auto begin = Clock::now();
        const auto reply = client.exchange(reading ? get : set);
        samples.push_back(std::chrono::duration<double, std::micro>(Clock::now() - begin).count());
        if (reply != (reading ? value : "OK")) {
            throw std::runtime_error("Server returned an unexpected benchmark response");
        }
    }
    return samples;
}

} // namespace

int main(int argc, char** argv)
{
    if (argc > 4 || (argc > 1 && std::string_view(argv[1]) == "--help")) {
        std::cout << "Usage: fluxkv_bench [PORT [CLIENTS [COMMANDS_PER_CLIENT]]]\n";
        return argc > 4 ? 1 : 0;
    }
    try {
        const auto port = static_cast<unsigned short>(
            argc > 1 ? fluxkv::number(argv[1], 1, 65535, "Invalid port") : 7379);
        const auto concurrency = argc > 2 ? fluxkv::number(argv[2], 1, 16, "Invalid client count") : 4;
        const auto count = argc > 3 ? fluxkv::number(argv[3], 2, 100000, "Invalid command count") : 10000;
        std::random_device random;
        const auto prefix = "bench-" + std::to_string(random()) + "-" + std::to_string(random()) + "-";
        std::vector<std::unique_ptr<fluxkv::WireClient>> clients;
        std::vector<std::string> keys;
        for (unsigned i = 0; i < concurrency; ++i) {
            clients.push_back(std::make_unique<fluxkv::WireClient>(port));
            keys.push_back(prefix + std::to_string(i));
            run(*clients.back(), keys.back(), 200);
        }
        std::vector<std::future<std::vector<double>>> results;
        std::promise<void> start;
        const auto gate = start.get_future().share();
        for (unsigned i = 0; i < concurrency; ++i) {
            results.push_back(std::async(std::launch::async, [&, i, gate] {
                gate.get();
                return run(*clients[i], keys[i], count);
            }));
        }
        const auto begin = Clock::now();
        start.set_value();
        for (auto& result : results) {
            result.wait();
        }
        const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
        for (unsigned i = 0; i < concurrency; ++i) {
            if (clients[i]->exchange("DEL " + keys[i]) != "INT 1") {
                throw std::runtime_error("Server could not remove a benchmark key");
            }
        }
        std::vector<double> samples;
        samples.reserve(static_cast<std::size_t>(concurrency) * count);
        for (auto& result : results) {
            auto batch = result.get();
            samples.insert(samples.end(), batch.begin(), batch.end());
        }
        std::sort(samples.begin(), samples.end());
        const auto percentile = [&](std::size_t p) { return samples[(samples.size() * p + 99) / 100 - 1]; };
        std::cout << "clients=" << concurrency << " commands=" << samples.size()
                  << std::fixed << std::setprecision(2) << " seconds=" << seconds
                  << " throughput_ops_s=" << samples.size() / seconds
                  << " p50_us=" << percentile(50) << " p95_us=" << percentile(95) << '\n';
    } catch (const std::exception& error) {
        std::cerr << "fluxkv_bench: " << error.what() << '\n';
        return 1;
    }
}
