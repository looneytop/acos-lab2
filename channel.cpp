#include "channel.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/file.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <unordered_set>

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

[[noreturn]] void bad_line(std::size_t line, const char* reason)
{
    throw std::runtime_error("line " + std::to_string(line) + ": " + reason);
}

bool valid_id(std::string_view id)
{
    if (id.size() != 36) {
        return false;
    }
    for (std::size_t i = 0; i < id.size(); ++i) {
        const char c = id[i];
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (c != '-') {
                return false;
            }
        } else if (!(('0' <= c && c <= '9') || ('a' <= c && c <= 'f'))) {
            return false;
        }
    }
    return true;
}

struct Row {
    std::string_view line;
    std::string_view state;
    std::string_view id;
    std::string_view value;
};

std::vector<Row> validate_snapshot(std::string_view snapshot)
{
    if (snapshot.size() > max_bytes) {
        throw std::runtime_error("file exceeds 64 KiB");
    }
    std::unordered_set<std::string_view> ids;
    std::vector<Row> rows;
    std::size_t offset = 0;
    while (offset < snapshot.size()) {
        const auto number = rows.size() + 1;
        if (number > max_lines) {
            bad_line(number, "file exceeds 256 lines");
        }
        const auto end = snapshot.find('\n', offset);
        if (end == std::string_view::npos) {
            bad_line(number, "missing final LF");
        }
        const auto line = snapshot.substr(offset, end - offset);
        const auto first_space = line.find(' ');
        if (first_space == std::string_view::npos) {
            bad_line(number, "missing ID field");
        }
        const auto state = line.substr(0, first_space);
        const auto fields = line.substr(first_space + 1);
        const auto second_space = fields.find(' ');
        const auto id = fields.substr(0, second_space);
        const auto value = second_space == std::string_view::npos
            ? std::string_view{} : fields.substr(second_space + 1);
        if (!valid_id(id)) {
            bad_line(number, "invalid ID");
        }
        if (!ids.insert(id).second) {
            bad_line(number, "duplicate ID");
        }

        if (state == "REQUEST") {
            if (value.empty() || value.size() > 32 ||
                value.find_first_not_of(
                    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-")
                    != std::string_view::npos) {
                bad_line(number, "invalid command");
            }
        } else if (state == "PROCESSING") {
            if (second_space != std::string_view::npos) {
                bad_line(number, "unexpected PROCESSING field");
            }
        } else if (state == "RESPONSE") {
            if (value != "pong") {
                bad_line(number, "invalid response");
            }
        } else if (state == "ERROR") {
            if (value != "BAD_REQUEST" && value != "SERVER_RESTARTED") {
                bad_line(number, "invalid error code");
            }
        } else {
            bad_line(number, "unknown state");
        }
        rows.push_back({line, state, id, value});
        offset = end + 1;
    }
    return rows;
}

void rewrite_file(int fd, const std::string& snapshot)
{
    rewind_file(fd);

    // Once writing starts, finish even after a stop signal.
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

std::string read_snapshot(int fd)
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
            throw std::runtime_error("file exceeds 64 KiB");
        }
    }
    return snapshot;
}
} // namespace

Channel::Channel(const char* path)
{
    do {
        fd_ = open(path, O_RDWR | O_CREAT, 0600);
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

std::optional<std::vector<Request>> Channel::exchange(
    const std::vector<Result>& completed, std::size_t slots, bool recover,
    const volatile std::sig_atomic_t* stop_requested)
{
    FileLock lock(fd_);
    if (!lock.locked()) {
        return std::nullopt;
    }
    const auto snapshot = read_snapshot(fd_);
    const auto rows = validate_snapshot(snapshot);
    std::vector<Request> requests;
    std::string updated;
    updated.reserve(snapshot.size());
    for (const auto& row : rows) {
        if (row.state == "PROCESSING" && recover) {
            updated += "ERROR ";
            updated += row.id;
            updated += " SERVER_RESTARTED";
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
            }
        } else if (row.state == "REQUEST" && requests.size() < slots) {
            requests.push_back({std::string(row.id), std::string(row.value)});
            updated += "PROCESSING ";
            updated += row.id;
        } else {
            updated += row.line;
        }
        updated += '\n';
    }
    const bool changed = updated != snapshot;
    if (changed) {
        validate_snapshot(updated);
    }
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
    return requests;
}
