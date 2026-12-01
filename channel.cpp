#include "channel.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/file.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <unordered_set>
#include <utility>

namespace {
constexpr std::size_t max_bytes = 64 * 1024;
constexpr std::size_t max_lines = 256;

[[noreturn]] void fail_io(const char* operation, int error = errno)
{
    throw std::system_error(error, std::generic_category(), operation);
}

class FileLock {
public:
    explicit FileLock(int fd) : fd_(fd)
    {
        for (;;) {
            if (flock(fd_, LOCK_EX | LOCK_NB) == 0) {
                locked_ = true;
                return;
            }
            if (errno == EWOULDBLOCK || errno == EAGAIN) {
                return;
            }
            if (errno != EINTR) {
                fail_io("flock(LOCK_EX)");
            }
        }
    }

    ~FileLock() { unlock(); }
    FileLock(const FileLock&) = delete;
    FileLock& operator=(const FileLock&) = delete;

    bool locked() const { return locked_; }
    int unlock()
    {
        if (!locked_) {
            return 0;
        }
        int result;
        do {
            result = flock(fd_, LOCK_UN);
        } while (result == -1 && errno == EINTR);
        if (result == -1) {
            return errno;
        }
        locked_ = false;
        return 0;
    }

private:
    int fd_;
    bool locked_ = false;
};

void rewind_file(int fd)
{
    while (lseek(fd, 0, SEEK_SET) == -1) {
        if (errno != EINTR) {
            fail_io("lseek");
        }
    }
}

constexpr std::string_view token_chars =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-";

bool valid_token(std::string_view token, std::size_t limit)
{
    return !token.empty() && token.size() <= limit &&
        token.find_first_not_of(token_chars) == std::string_view::npos;
}

struct Row {
    std::string_view line;
    std::string_view state;
    std::string_view id;
    std::string_view value;
};

std::optional<Row> parse_row(std::string_view line)
{
    const auto first_space = line.find(' ');
    if (first_space == std::string_view::npos) {
        return std::nullopt;
    }
    const auto state = line.substr(0, first_space);
    const auto fields = line.substr(first_space + 1);
    const auto second_space = fields.find(' ');
    const auto id = fields.substr(0, second_space);
    const auto value = second_space == std::string_view::npos
        ? std::string_view{} : fields.substr(second_space + 1);
    if (!valid_token(id, 64)) {
        return std::nullopt;
    }
    const bool valid =
        (state == "REQUEST" && valid_token(value, 32)) ||
        (state == "PROCESSING" && second_space == std::string_view::npos) ||
        (state == "RESPONSE" && value == "pong") ||
        (state == "ERROR" && (value == "BAD_REQUEST" || value == "SERVER_RESTARTED"));
    return valid ? std::optional<Row>(Row{line, state, id, value}) : std::nullopt;
}

std::vector<Row> read_rows(std::string_view snapshot)
{
    std::unordered_set<std::string_view> ids;
    std::vector<Row> rows;
    std::size_t offset = 0;
    for (std::size_t number = 1; offset < snapshot.size(); ++number) {
        const auto end = snapshot.find('\n', offset);
        if (end == std::string_view::npos) {
            std::fprintf(stderr, "channel: dropped incomplete line %zu\n", number);
            break;
        }
        const auto row = parse_row(snapshot.substr(offset, end - offset));
        if (!row) {
            std::fprintf(stderr, "channel: dropped invalid line %zu\n", number);
        } else if (rows.size() == max_lines) {
            std::fprintf(stderr, "channel: dropped line %zu beyond queue limit\n", number);
        } else if (!ids.insert(row->id).second) {
            std::fprintf(stderr, "channel: dropped duplicate ID on line %zu\n", number);
        } else {
            rows.push_back(*row);
        }
        offset = end + 1;
    }
    return rows;
}

void rewrite_file(int fd, const std::string& snapshot)
{
    rewind_file(fd);

    // Если начали запись, дописываем файл до конца даже при остановке.
    std::size_t offset = 0;
    while (offset < snapshot.size()) {
        const auto count = write(fd, snapshot.data() + offset, snapshot.size() - offset);
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            fail_io("write: file may have been partially modified");
        }
        if (count == 0) {
            throw std::runtime_error("write made no progress: file may have been partially modified");
        }
        offset += static_cast<std::size_t>(count);
    }
    while (ftruncate(fd, static_cast<off_t>(snapshot.size())) == -1) {
        if (errno != EINTR) {
            fail_io("ftruncate: file may have been partially modified");
        }
    }
}

std::optional<std::string> read_snapshot(int fd)
{
    rewind_file(fd);
    std::string snapshot;
    std::array<char, 4096> buffer;
    for (;;) {
        const auto count = read(fd, buffer.data(), buffer.size());
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            fail_io("read");
        }
        if (count == 0) {
            break;
        }
        snapshot.append(buffer.data(), static_cast<std::size_t>(count));
        if (snapshot.size() > max_bytes) {
            return std::nullopt;
        }
    }
    return snapshot;
}
}

Channel::Channel(const char* path, std::chrono::seconds retention)
    : retention_(retention)
{
    do {
        fd_ = open(path, O_RDWR | O_CREAT | O_NONBLOCK, 0600);
    } while (fd_ == -1 && errno == EINTR);
    if (fd_ == -1) {
        fail_io("open");
    }
    struct stat info {};
    if (fstat(fd_, &info) == -1) {
        const int error = errno;
        close(fd_);
        fail_io("fstat", error);
    }
    if (!S_ISREG(info.st_mode)) {
        close(fd_);
        throw std::runtime_error("channel is not a regular file");
    }
}

Channel::~Channel()
{
    close(fd_);
}

std::optional<Channel::Exchange> Channel::exchange(
    const std::vector<Result>& completed, std::size_t slots, bool recover,
    const volatile std::sig_atomic_t* stop_requested)
{
    FileLock lock(fd_);
    if (!lock.locked()) {
        return std::nullopt;
    }
    const auto snapshot = read_snapshot(fd_);
    if (!snapshot) {
        if (!oversized_) {
            std::fprintf(stderr, "channel: file exceeds 64 KiB; waiting for repair\n");
        }
        oversized_ = true;
        return std::nullopt;
    }
    oversized_ = false;
    const auto rows = read_rows(*snapshot);
    const auto now = Clock::now();
    decltype(terminal_since_) terminal_since;
    Exchange exchange;
    std::string updated;
    updated.reserve(snapshot->size());
    for (const auto& row : rows) {
        if (row.state == "PROCESSING" && recover) {
            updated += "ERROR ";
            updated += row.id;
            updated += " SERVER_RESTARTED";
            terminal_since.emplace(row.id, now);
            exchange.published.push_back({std::string(row.id), false, "SERVER_RESTARTED"});
        } else if (row.state == "PROCESSING") {
            const auto result = std::find_if(completed.begin(), completed.end(),
                [&row](const Result& item) { return item.id == row.id; });
            if (result == completed.end()) {
                updated += row.line;
            } else {
                updated += result->ok ? "RESPONSE " : "ERROR ";
                updated += row.id;
                updated += ' ';
                updated += result->value;
                terminal_since.emplace(row.id, now);
                exchange.published.push_back(*result);
            }
        } else if (row.state == "REQUEST" && exchange.requests.size() < slots) {
            exchange.requests.push_back({std::string(row.id), std::string(row.value)});
            updated += "PROCESSING ";
            updated += row.id;
        } else {
            if (row.state == "RESPONSE" || row.state == "ERROR") {
                const auto previous = terminal_since_.find(std::string(row.id));
                const auto since = previous == terminal_since_.end() ? now : previous->second;
                if (now - since >= retention_) {
                    continue;
                }
                terminal_since.emplace(row.id, since);
            }
            updated += row.line;
        }
        updated += '\n';
    }
    const bool changed = updated != *snapshot;
    const bool interrupted = stop_requested && *stop_requested;
    if (changed && !interrupted) {
        rewrite_file(fd_, updated);
    }
    if (const int error = lock.unlock(); error != 0) {
        fail_io("flock(LOCK_UN)", error);
    }
    if (interrupted) {
        return std::nullopt;
    }
    terminal_since_ = std::move(terminal_since);
    return exchange;
}
