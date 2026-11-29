#pragma once
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

struct Request {
    std::string id;
    std::string command;
};

struct Result {
    std::string id;
    bool ok;
    std::string value;
};

class WorkerPool {
public:
    explicit WorkerPool(std::size_t workers);
    ~WorkerPool();

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    void submit(Request request);
    std::vector<Result> take_completed();
    void close_and_join();

private:
    void run();
    static Result handle(const Request& request);

    std::mutex mu;
    std::condition_variable cv;
    std::deque<Request> todo;
    std::vector<Result> done;
    std::vector<std::thread> threads;
    bool closed = false;
};
