#include "worker_pool.hpp"

#include <algorithm>
#include <cctype>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace {
constexpr std::size_t max_workers = 32;
}

WorkerPool::WorkerPool(std::size_t workers) {
    if (workers < 1 || workers > max_workers) {
        throw std::invalid_argument("workers must be in 1..32");
    }
    try {
        threads.reserve(workers);
        for (std::size_t i = 0; i < workers; ++i) {
            threads.emplace_back(&WorkerPool::run, this);
        }
    } catch (...) {
        close_and_join();
        throw;
    }
}

WorkerPool::~WorkerPool() {
    close_and_join();
}

void WorkerPool::submit(Request request) {
    {
        std::lock_guard<std::mutex> lk(mu);
        if (closed) {
            throw std::runtime_error("pool is closed");
        }
        todo.push_back(std::move(request));
    }
    cv.notify_one();
}

std::vector<Result> WorkerPool::take_completed() {
    std::vector<Result> out;
    std::lock_guard<std::mutex> lk(mu);
    out.swap(done);
    return out;
}

void WorkerPool::close_and_join() {
    std::vector<std::thread> old;
    {
        std::lock_guard<std::mutex> lk(mu);
        closed = true;
        old.swap(threads);
    }
    cv.notify_all();
    for (auto& t : old) {
        if (t.joinable()) t.join();
    }
}

void WorkerPool::run() {
    for (;;) {
        Request req;
        {
            std::unique_lock<std::mutex> lk(mu);
            cv.wait(lk, [this] { return !todo.empty() || closed; });
            if (todo.empty()) return;
            req = std::move(todo.front());
            todo.pop_front();
        }

        Result res;
        try {
            res = handle(req);
        } catch (...) {
            res = Result{req.id, false, "BAD_REQUEST"};
        }

        std::lock_guard<std::mutex> lk(mu);
        done.push_back(std::move(res));
    }
}

Result WorkerPool::handle(const Request& request) {
    constexpr std::string_view ping = "ping";
    if (std::equal(request.command.begin(), request.command.end(), ping.begin(), ping.end(),
                   [](unsigned char actual, char expected) {
                       return std::tolower(actual) == expected;
                   })) {
        return Result{request.id, true, "pong"};
    }
    return Result{request.id, false, "BAD_REQUEST"};
}
