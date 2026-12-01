#include "channel.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <exception>
#include <iterator>
#include <pthread.h>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace {
volatile std::sig_atomic_t stop_requested = 0;
constexpr std::size_t max_in_flight = 32;
constexpr std::chrono::milliseconds poll_interval{20};

void request_stop(int)
{
    stop_requested = 1;
}

void log_responses(const std::vector<Result>& results)
{
    for (const auto& result : results) {
        std::fprintf(stderr, "%s %s %s\n", result.ok ? "RESPONSE" : "ERROR",
                     result.id.c_str(), result.value.c_str());
    }
}

void run(Channel& channel, WorkerPool& pool)
{
    std::size_t in_flight = 0;
    bool recover = true;
    std::vector<Result> pending;
    while (!stop_requested) {
        auto completed = pool.take_completed();
        pending.insert(pending.end(), std::make_move_iterator(completed.begin()),
                       std::make_move_iterator(completed.end()));
        // Сначала разбираем готовые ответы, потом берём новые запросы.
        const auto slots = max_in_flight - (in_flight - pending.size());
        auto exchange = channel.exchange(pending, slots, recover, &stop_requested);
        if (exchange) {
            recover = false;
            in_flight = in_flight - pending.size() + exchange->requests.size();
            pending.clear();
            log_responses(exchange->published);
            for (auto& request : exchange->requests) {
                std::fprintf(stderr, "REQUEST %s %s\n", request.id.c_str(),
                             request.command.c_str());
                pool.submit(std::move(request));
            }
        }
        if (!stop_requested) {
            std::this_thread::sleep_for(poll_interval);
        }
    }

    pool.close_and_join();
    auto completed = pool.take_completed();
    pending.insert(pending.end(), std::make_move_iterator(completed.begin()),
                   std::make_move_iterator(completed.end()));
    if (pending.empty()) {
        return;
    }

    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    do {
        if (auto exchange = channel.exchange(pending, 0, false)) {
            log_responses(exchange->published);
            return;
        }
        std::this_thread::sleep_until(std::min(deadline, Clock::now() + poll_interval));
    } while (Clock::now() < deadline);
    throw std::runtime_error("channel remained locked: could not publish final results");
}
}

int main(int argc, char* argv[])
{
    if (argc > 4) {
        std::fprintf(stderr, "Usage: %s [channel-file [workers [retention-seconds]]]\n", argv[0]);
        return 1;
    }
    const char* path = argc >= 2 ? argv[1] : "./channel.txt";
    std::size_t workers = 4;
    if (argc >= 3) {
        const std::string_view value(argv[2]);
        const auto end = value.data() + value.size();
        const auto parsed = std::from_chars(value.data(), end, workers);
        if (parsed.ec != std::errc{} || parsed.ptr != end || workers < 1 || workers > 32) {
            std::fprintf(stderr, "workers must be in 1..32\n");
            return 1;
        }
    }

    int retention_seconds = 120;
    if (argc == 4) {
        const std::string_view value(argv[3]);
        const auto end = value.data() + value.size();
        const auto parsed = std::from_chars(value.data(), end, retention_seconds);
        if (parsed.ec != std::errc{} || parsed.ptr != end ||
            retention_seconds < 1 || retention_seconds > 86400) {
            std::fprintf(stderr, "retention-seconds must be in 1..86400\n");
            return 1;
        }
    }

    try {
        struct sigaction action {};
        action.sa_handler = request_stop;
        if (sigemptyset(&action.sa_mask) == -1 ||
            sigaction(SIGINT, &action, nullptr) == -1 ||
            sigaction(SIGTERM, &action, nullptr) == -1) {
            throw std::system_error(errno, std::generic_category(), "install signal handlers");
        }

        sigset_t signals;
        if (sigemptyset(&signals) == -1 || sigaddset(&signals, SIGINT) == -1 ||
            sigaddset(&signals, SIGTERM) == -1) {
            throw std::system_error(errno, std::generic_category(), "prepare stop signals");
        }

        Channel channel(path, std::chrono::seconds(retention_seconds));
        // Сигнал остановки обрабатывает только главный поток.
        int error = pthread_sigmask(SIG_BLOCK, &signals, nullptr);
        if (error != 0) {
            throw std::system_error(error, std::generic_category(), "block stop signals");
        }
        WorkerPool pool(workers);
        error = pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
        if (error != 0) {
            throw std::system_error(error, std::generic_category(), "unblock stop signals");
        }
        std::fprintf(stderr, "Server started: file=%s workers=%zu\n", path, workers);
        run(channel, pool);
        std::fprintf(stderr, "Server stopped\n");
    } catch (const std::exception& error) {
        std::fprintf(stderr, "%s: %s\n", path, error.what());
        return 1;
    }
}
