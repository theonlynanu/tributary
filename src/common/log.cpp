#include "log.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <initializer_list>
#include <mutex>

#include "common/unique_fd.h"

namespace tributary {
namespace {

/**
 * Logging state guarded by its own mutex
 */
struct LogState {
    std::mutex mu;
    std::string node = "unnamed";
    UniqueFd file;
    LogLevel min_level = LogLevel::kInfo;
};

/**
 * Creates a function-local static  on first use. Thread-safe.
 */
LogState& State() {
    static LogState state;
    return state;
}

const char* LevelName(LogLevel level) {
    switch (level) {
        case LogLevel::kDebug:
            return "debug";
        case LogLevel::kInfo:
            return "info";
        case LogLevel::kWarn:
            return "warn";
        case LogLevel::kError:
            return "error";
    }
    return "info";
}

int64_t NowMicroSec() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

void WriteLine(int fd, const std::string& s) {
    size_t done = 0;
    while (done < s.size()) {
        const ssize_t w = ::write(fd, s.data() + done, s.size() - done);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) return;
        done += static_cast<size_t>(w);
    }
}

}  // namespace

std::string JsonQuote(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 2);
    out += '"';

    for (const char ch : s) {
        const unsigned char c = static_cast<unsigned char>(ch);
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (c < 0x20) {  // other control characters
                    char buf[7];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out += ch;
                }
        }
    }
    out += '"';
    return out;
}

LogField::LogField(const char* key, std::string_view value)
    : key_(key), json_(JsonQuote(value)) {}

LogField::LogField(const char* key, bool value)
    : key_(key), json_(value ? "true" : "false") {}

LogField::LogField(const char* key, double value) : key_(key) {
    if (!std::isfinite(value)) {
        json_ = "null";  // no NaN or infinity
        return;
    }

    char buf[32];
    std::snprintf(buf, sizeof(buf), "%.17g", value);
    json_ = buf;
}

bool InitLogging(const std::string& node, const std::string& file_path,
                 LogLevel min_level) {
    LogState& state = State();
    std::lock_guard<std::mutex> lock(state.mu);
    state.node = node;
    state.min_level = min_level;
    state.file.reset();
    if (file_path.empty()) return true;

    // O_APPEND: every write lands at current EOF even if another process is
    // appending too
    state.file.reset(::open(file_path.c_str(),
                            O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644));
    return state.file.valid();
}

void ShutdownLogging() {
    LogState& state = State();
    std::lock_guard<std::mutex> lock(state.mu);
    state.file.reset();
}

void Log(LogLevel level, std::string_view event,
         std::initializer_list<LogField> fields) {
    LogState& state = State();

    // Builds the whole line before taking the lock
    std::string line;
    line.reserve(128);
    line += "{\"ts_us\":";
    line += std::to_string(NowMicroSec());

    std::string node;

    {
        std::lock_guard<std::mutex> lock(state.mu);
        if (level < state.min_level) return;
        node = state.node;
    }

    line += ",\"node\":";
    line += JsonQuote(node);
    line += ",\"level\":\"";
    line += LevelName(level);
    line += "\",\"event\":";
    line += JsonQuote(event);
    for (const LogField& f : fields) {
        line += ',';
        line += JsonQuote(f.key());
        line += ':';
        line += f.json();
    }

    line += "}\n";

    std::lock_guard<std::mutex> lock(state.mu);
    WriteLine(state.file.valid() ? state.file.get() : STDERR_FILENO, line);
}

}  // namespace tributary
