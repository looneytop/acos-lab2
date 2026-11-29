#ifndef CHANNEL_HPP
#define CHANNEL_HPP

#include "worker_pool.hpp"

#include <csignal>
#include <optional>

class Channel {
public:
    explicit Channel(const char* path);
    ~Channel();

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    std::optional<std::vector<Request>> exchange(
        const std::vector<Result>& completed, std::size_t slots, bool recover,
        const volatile std::sig_atomic_t* stop_requested = nullptr);

private:
    int fd_;
};

#endif
