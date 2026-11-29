#include "worker_pool.hpp"

#include <cassert>
#include <chrono>
#include <iostream>
#include <map>
#include <stdexcept>

#ifdef NDEBUG
#error "tests need assert: build without -DNDEBUG"
#endif

static std::map<std::string, Result> collect(WorkerPool& pool, std::size_t n) {
    std::map<std::string, Result> got;
    for (int i = 0; i < 500 && got.size() < n; ++i) {
        for (auto& r : pool.take_completed()) got[r.id] = r;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return got;
}

int main() {
    for (std::size_t w : {1u, 4u}) {
        WorkerPool pool(w);
        for (int i = 0; i < 100; ++i) {
            pool.submit({"id" + std::to_string(i), i % 10 == 0 ? "noop" : "ping"});
        }
        auto got = collect(pool, 100);
        assert(got.size() == 100);
        for (int i = 0; i < 100; ++i) {
            auto& r = got.at("id" + std::to_string(i));
            if (i % 10 == 0) {
                assert(!r.ok && r.value == "BAD_REQUEST");
            } else {
                assert(r.ok && r.value == "pong");
            }
        }
    }

    {
        WorkerPool pool(2);
        for (int i = 0; i < 50; ++i) {
            pool.submit({"x" + std::to_string(i), "ping"});
        }
        pool.close_and_join();
        pool.close_and_join();
        assert(pool.take_completed().size() == 50);

        bool threw = false;
        try {
            pool.submit({"late", "ping"});
        } catch (const std::runtime_error&) {
            threw = true;
        }
        assert(threw);
    }

    { WorkerPool pool(3); }

    for (std::size_t n : {0u, 33u}) {
        bool threw = false;
        try {
            WorkerPool pool(n);
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        assert(threw);
    }

    std::cout << "all ok\n";
}
