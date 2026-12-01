#ifndef CHANNEL_HPP
#define CHANNEL_HPP

#include "worker_pool.hpp"

#include <chrono>
#include <csignal>
#include <optional>
#include <string>
#include <unordered_map>

class Channel {
public:
    struct Exchange {
        std::vector<Request> requests;
        std::vector<Result> published;
    };

    Channel(const char* path, std::chrono::seconds retention);
    ~Channel();

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    std::optional<Exchange> exchange(
        const std::vector<Result>& completed, std::size_t slots, bool recover,
        const volatile std::sig_atomic_t* stop_requested = nullptr);

private:
    using Clock = std::chrono::steady_clock;
    int fd_;
    std::chrono::seconds retention_;
    std::unordered_map<std::string, Clock::time_point> terminal_since_;
    bool oversized_ = false;
};

#endif
